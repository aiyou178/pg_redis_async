"""Keep proxy scheduling independent of Python writer and observer threads."""

import multiprocessing

from proxy import DelayLink, Relay


def serve(channel, tls, port):
    link = (DelayLink if tls else Relay)(port)
    try:
        channel.send(link.port)
        while True:
            action, name, value = channel.recv()
            if action == "close":
                break
            if action == "set":
                setattr(link, name, value)
                channel.send(None)
            else:
                result = getattr(link, name)
                channel.send(dict(result) if name == "counts" else result)
    except EOFError:
        pass
    finally:
        link.close()
        channel.close()


class BenchmarkLink:
    settings = {"online", "blackhole", "delay", "watch_after", "first_success"}

    def __init__(self, port, tls=False):
        context = multiprocessing.get_context("spawn")
        self.channel, child = context.Pipe()
        self.process = context.Process(
            target=serve, args=(child, tls, port), daemon=True
        )
        self.process.start()
        child.close()
        self.port = self.receive()

    def receive(self):
        if not self.channel.poll(10):
            raise TimeoutError("benchmark relay control timed out")
        return self.channel.recv()

    def __getattr__(self, name):
        if name not in self.settings and name != "counts":
            raise AttributeError(name)
        self.channel.send(("get", name, None))
        return self.receive()

    def __setattr__(self, name, value):
        if name in self.settings:
            self.channel.send(("set", name, value))
            self.receive()
        else:
            super().__setattr__(name, value)

    def close(self):
        try:
            if self.process.is_alive():
                self.channel.send(("close", None, None))
        finally:
            self.channel.close()
            self.process.join(3)
            if self.process.is_alive():
                self.process.terminate()
                self.process.join()
