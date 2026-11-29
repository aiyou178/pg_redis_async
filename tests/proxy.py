"""RESP2 relay for a test-owned endpoint. Stop at request/reply boundaries, without sleeps."""

from collections import Counter

import asyncio
import threading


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
        self.arm = None
        self.error = None
        self.delay = 0
        self.counts = Counter()
        self.hit = threading.Event()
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
        self.release.clear()
        self.arm = name

    def inject(self, message):
        self.hit.clear()
        self.error = message

    async def serve(self, client, outgoing):
        upstream = None
        try:
            if not self.online:
                return
            remote, upstream = await asyncio.open_connection("127.0.0.1", self.upstream)
            while True:
                req, args = await frame(client)
                if not self.online:
                    return
                if isinstance(args, list):
                    command = args[0].decode().upper()
                    self.counts[command] += 1
                    if command == "EVALSHA" and self.error:
                        message, self.error = self.error, None
                        outgoing.write(b"-" + message + b"\r\n")
                        await outgoing.drain()
                        self.hit.set()
                        continue
                if self.delay:
                    await asyncio.sleep(self.delay)
                mode = None
                if isinstance(args, list) and args[0].upper() == (
                    b"EVAL"
                    if self.arm in ("late_install", "lost_install")
                    else b"EVALSHA"
                ):
                    mode, self.arm = self.arm, None
                if mode in ("late_write", "late_install"):
                    self.hit.set()
                    while not self.release.is_set():
                        await asyncio.sleep(0.01)
                upstream.write(req)
                await upstream.drain()
                reply, _ = await frame(remote)
                if mode in ("lost_reply", "lost_install"):
                    self.hit.set()
                    while not self.release.is_set():
                        await asyncio.sleep(0.01)
                    return
                if self.delay:
                    await asyncio.sleep(self.delay)
                outgoing.write(reply)
                await outgoing.drain()
        except (OSError, asyncio.IncompleteReadError):
            pass
        finally:
            outgoing.close()
            if upstream:
                upstream.close()

    def close(self):
        self.release.set()
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(3)
