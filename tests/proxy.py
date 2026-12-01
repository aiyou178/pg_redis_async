"""Full-duplex RESP2 relay with fixed propagation delay and explicit fault gates.

Delay is scheduled from each frame's arrival, not after the previous reply.
A pipeline therefore pays one propagation RTT rather than one sleep per command.
"""

from collections import Counter

import asyncio
import threading
import time


async def frame(r):
    line = await r.readuntil(b"\r\n")
    if line[:1] == b"$" and int(line[1:]) >= 0:
        value = await r.readexactly(int(line[1:]) + 2)
        return line + value, value[:-2]
    if line[:1] == b"*":
        parts = [await frame(r) for _ in range(max(0, int(line[1:])))]
        return line + b"".join(x[0] for x in parts), [x[1] for x in parts]
    return line, None


class Relay:
    def __init__(self, port):
        self.upstream = port
        self.online = True
        self.blackhole = False
        self.arm = None
        self.error = None
        self.repeat_error = False
        self.delay = 0
        self.counts = Counter()
        self.steps = None
        self.watch_after = None
        self.first_success = None
        self.hit = threading.Event()
        self.executed = threading.Event()
        self.release = threading.Event()
        self.started = threading.Event()
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()
        self.started.wait(5)

    def run(self):
        asyncio.set_event_loop(self.loop)
        self.server = self.loop.run_until_complete(
            asyncio.start_server(self.serve, "127.0.0.1", 0)
        )
        self.port = self.server.sockets[0].getsockname()[1]
        self.started.set()
        self.loop.run_forever()
        self.server.close()
        for t in asyncio.all_tasks(self.loop):
            t.cancel()
        self.loop.run_until_complete(
            asyncio.gather(*asyncio.all_tasks(self.loop), return_exceptions=True)
        )
        self.loop.close()

    def fault(self, name):
        self.hit.clear()
        self.executed.clear()
        self.release.clear()
        self.arm = name

    def inject(self, message, repeat=False):
        self.hit.clear()
        self.repeat_error = repeat
        self.error = message

    async def serve(self, client, outgoing):
        upstream = None
        tasks = []
        try:
            if not self.online:
                return
            remote, upstream = await asyncio.open_connection("127.0.0.1", self.upstream)
            requests = asyncio.Queue(1024)
            response_plan = asyncio.Queue(1024)
            replies = asyncio.Queue(1024)
            held_request = False
            held_executed = asyncio.Event()

            async def read_requests():
                nonlocal held_request
                while True:
                    try:
                        req, args = await frame(client)
                    except asyncio.IncompleteReadError:
                        # A delayed old request must still reach real Redis
                        # after its client timed out/closed. Otherwise the late
                        # write/install test would merely prove TCP cancellation.
                        if held_request:
                            await held_executed.wait()
                        return
                    if not self.online:
                        return
                    mode = message = None
                    is_apply = False
                    if isinstance(args, list):
                        command = args[0].decode().upper()
                        is_apply = command == "EVALSHA"
                        self.counts[command] += 1
                        if command == "EVALSHA" and self.error:
                            message = self.error
                            if not self.repeat_error:
                                self.error = None
                        if command == (
                            "EVAL"
                            if self.arm in ("late_install", "lost_install")
                            else "EVALSHA"
                        ):
                            mode, self.arm = self.arm, None
                            if mode in ("late_write", "late_install"):
                                held_request = True
                    await requests.put(
                        (self.loop.time() + self.delay, req, mode, message, is_apply)
                    )

            async def forward_requests():
                while True:
                    due, req, mode, message, is_apply = await requests.get()
                    await asyncio.sleep(max(0, due - self.loop.time()))
                    if not self.online:
                        return
                    if is_apply and self.blackhole:
                        self.counts["blackholed_apply"] += 1
                    while is_apply and self.blackhole:
                        await asyncio.sleep(0.005)
                    if mode in ("late_write", "late_install"):
                        self.hit.set()
                        while not self.release.is_set():
                            await asyncio.sleep(0.002)
                    if message is None:
                        upstream.write(req)
                        await upstream.drain()
                    await response_plan.put(
                        (
                            mode,
                            message,
                            is_apply,
                            req if is_apply and self.steps is not None else None,
                        )
                    )

            async def read_replies():
                while True:
                    mode, message, is_apply, request = await response_plan.get()
                    if message is None:
                        reply, _ = await frame(remote)
                    else:
                        reply = b"-" + message + b"\r\n"
                    if is_apply and reply.startswith(b":1\r\n"):
                        self.counts["successful_apply"] += 1
                        if self.watch_after is not None and self.first_success is None:
                            self.first_success = time.monotonic()
                    if request is not None and self.steps is not None:
                        release = threading.Event()
                        self.steps.put((request, reply, release))
                        until = self.loop.time() + 5
                        while (
                            not release.is_set()
                            and self.steps is not None
                            and self.loop.time() < until
                        ):
                            await asyncio.sleep(0.001)
                    if mode in ("late_write", "late_install"):
                        held_executed.set()
                        self.executed.set()
                    if mode in ("lost_reply", "lost_install", "late_reply"):
                        self.hit.set()
                    await replies.put(
                        (self.loop.time() + self.delay, reply, mode, message)
                    )

            async def forward_replies():
                while True:
                    due, reply, mode, message = await replies.get()
                    await asyncio.sleep(max(0, due - self.loop.time()))
                    if mode in ("lost_reply", "lost_install", "late_reply"):
                        while not self.release.is_set():
                            await asyncio.sleep(0.002)
                        if mode != "late_reply":
                            return
                    outgoing.write(reply)
                    await outgoing.drain()
                    if message is not None:
                        self.hit.set()

            tasks = [
                asyncio.create_task(call())
                for call in (
                    read_requests,
                    forward_requests,
                    read_replies,
                    forward_replies,
                )
            ]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            outgoing.close()
            if upstream:
                upstream.close()

    def close(self):
        self.release.set()
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(3)


class DelayLink(Relay):
    """Opaque full-duplex propagation delay, including TLS records."""

    async def serve(self, client, outgoing):
        upstream = None
        tasks = []
        try:
            remote, upstream = await asyncio.open_connection("127.0.0.1", self.upstream)

            async def direction(reader, writer):
                queue = asyncio.Queue(1024)

                async def receive():
                    while data := await reader.read(65536):
                        await queue.put((self.loop.time() + self.delay, data))
                    await queue.put((self.loop.time(), None))

                async def forward():
                    while True:
                        due, data = await queue.get()
                        await asyncio.sleep(max(0, due - self.loop.time()))
                        if data is None:
                            return
                        writer.write(data)
                        await writer.drain()

                pair = [asyncio.create_task(receive()), asyncio.create_task(forward())]
                try:
                    await asyncio.wait(pair, return_when=asyncio.FIRST_EXCEPTION)
                finally:
                    for task in pair:
                        task.cancel()
                    await asyncio.gather(*pair, return_exceptions=True)

            tasks = [
                asyncio.create_task(direction(client, upstream)),
                asyncio.create_task(direction(remote, outgoing)),
            ]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            outgoing.close()
            if upstream:
                upstream.close()
