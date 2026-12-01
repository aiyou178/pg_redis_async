"""Configure disposable destinations through the same bound SQL API as consumers."""

from psycopg.types.json import Jsonb


def add(conn, name, host, security=None, **settings):
    config = {
        "host": host,
        "security": {"auth": "none"} if security is None else security,
        **settings,
    }
    conn.execute("SELECT redis_async.add_destination(%s,%s)", (name, Jsonb(config)))


def rotate(conn, name, security):
    return conn.execute(
        "SELECT (redis_async.set_destination_security(%s,%s)).generation",
        (name, Jsonb(security)),
    ).fetchone()[0]


def restored_mtls(c, connect, redis, material):
    """Restore a certificate-only destination, reprovision TLS and measure Redis AUTH."""
    import re
    import shutil
    from pathlib import Path
    from psycopg.errors import ObjectNotInPrerequisiteState
    from upgrade import allow, dump, restore

    pg = Path(shutil.which("pg_dump")).parent
    socket = Path(c.execute("SHOW unix_socket_directories").fetchone()[0])
    port = c.execute("SELECT port FROM redis_async.target WHERE name='a'").fetchone()[0]
    c.execute("CREATE DATABASE cert_source")
    c.execute("CREATE DATABASE cert_clone")
    with connect("cert_source") as source:
        source.execute("CREATE EXTENSION pg_redis_async")
        add(
            source,
            "a",
            "localhost",
            material,
            port=port,
            db=8,
            tls_server_name="cache-a.test",
        )
        add(source, "b", "unused.invalid")
        source.execute(Path(__file__).with_name("consumer.sql").read_text())
    archive = dump(pg, socket, "cert_source")
    restore(pg, socket, "cert_clone", archive)
    with connect("cert_clone") as clone:
        info = clone.execute("SELECT limits FROM redis_async.stats('a')").fetchone()[0]
        assert (
            info["auth_mode"] == "none"
            and info["requires_tls_material"]
            and not info["security_configured"]
        )
        try:
            clone.execute("SELECT redis_async.set_enabled('a',true)")
        except ObjectNotInPrerequisiteState as error:
            assert error.diag.message_primary == "credentials"
        else:
            raise AssertionError(
                "restored private TLS target was enabled without its identity"
            )

        def auth_stats():
            stats = redis(0, "INFO", "commandstats", auth=False)
            return next(
                (
                    line
                    for line in stats.splitlines()
                    if re.match(r"^cmdstat_auth:", line)
                ),
                "",
            )

        before = auth_stats()
        rotate(clone, "a", material)
        fence = clone.execute(
            "SELECT fence_key FROM redis_async.stats('a')"
        ).fetchone()[0]
        assert redis(0, "SET", fence, "0" * 20, "NX", db=8, auth=False) == "OK"
        allow(c, "queue,cert_clone")
        clone.execute(
            "SELECT redis_async.set_enabled('a',true); SELECT redis_async.request_worker_start()"
        )
        clone.execute("INSERT INTO demo.item VALUES('tls_clone','cert only')")
        ticket = clone.execute(
            "SELECT (redis_async.enqueue('a','item','tls_clone')).seq"
        ).fetchone()[0]
        assert (
            clone.execute(
                "SELECT (redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt],10000)).outcome",
                (ticket,),
            ).fetchone()[0]
            == "applied"
        )
        assert redis(0, "GET", "demo:tls_clone", db=8, auth=False) == "cert only"
        after = auth_stats()

        # Ignore rates/timing fields, compare the server's actual AUTH call count.
        def calls(line):
            found = re.search(r"\bcalls=(\d+)", line)
            return int(found[1]) if found else 0

        assert calls(after) == calls(before)
        token = clone.execute(
            "SELECT redis_async.request_worker_stop()::text"
        ).fetchone()[0]
        assert (
            clone.execute(
                "SELECT (redis_async.wait_worker_stopped(%s,5000)).outcome", (token,)
            ).fetchone()[0]
            == "stopped"
        )
    allow(c, "queue")
    c.execute("DROP DATABASE cert_clone;")
    c.execute("DROP DATABASE cert_source;")
    print(
        "PASS logical restore of certificate-only destination, private TLS replenishment and zero Redis AUTH calls",
        flush=True,
    )


class FileOpenProbe:
    """Watch even unsuccessful reads after a successful open on Linux."""

    def __init__(self, path):
        import ctypes
        import os
        import sys

        self.fd = None
        if sys.platform != "linux":
            return
        libc = ctypes.CDLL(None, use_errno=True)
        self.fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if (
            self.fd < 0 or libc.inotify_add_watch(self.fd, os.fsencode(path), 0x20) < 0
        ):  # IN_OPEN
            raise OSError(ctypes.get_errno(), "inotify setup failed")
        with path.open("rb"):
            pass
        assert self.opened(), "file-open monitor failed its positive control"

    def opened(self):
        import os

        if self.fd is None:
            return False
        try:
            return bool(os.read(self.fd, 8192))
        except BlockingIOError:
            return False

    def close(self):
        import os

        if self.fd is not None:
            os.close(self.fd)
