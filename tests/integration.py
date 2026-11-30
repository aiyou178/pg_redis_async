#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["psycopg[binary]>=3.2,<4"]
# ///
"""Real PostgreSQL + two disposable Redis hosts. No connection string or existing service accepted."""

from destinations import FileOpenProbe, add, rotate

import argparse
import contextlib
import hashlib
import json
import os
import secrets
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import psycopg
from database import contracts, installation, remove_fixture_tree
from proxy import DelayLink, Relay


def cmd(*args, **kw):
    try:
        return subprocess.check_output([str(x) for x in args], text=True, **kw).strip()
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"{Path(args[0]).name} returned {e.returncode}") from None


def until(f, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if result := f():
            return result
        time.sleep(0.03)
    raise AssertionError(f"timed out: {f.__code__.co_firstlineno}")


@contextlib.contextmanager
def rejected(match=None):
    try:
        yield
    except psycopg.Error as e:
        if match:
            assert match in str(e), e
    else:
        raise AssertionError("expected PostgreSQL rejection")


def run(
    package,
    image,
    image_b=None,
    pgtap_sql=None,
    sql_only=False,
    upgrade_from=None,
    benchmark_case=None,
    benchmark_seconds=60,
    benchmark_output="benchmark.json",
    benchmark_options=None,
):
    options = benchmark_options or {}
    if (
        benchmark_case == "B06" and options.get("wait_mode", "compare") == "compare"
    ) or (benchmark_case in ("B04", "B05") and "extension_first" not in options):
        trials = []
        modes = (
            ["latch", "poll", "poll", "latch"]
            if benchmark_case == "B06"
            else ["latch", "latch"]
        )
        with tempfile.TemporaryDirectory(prefix="pgra-trials-") as directory:
            for index, mode in enumerate(modes):
                trial = Path(directory) / f"{index}.json"
                run(
                    package,
                    image,
                    image_b,
                    pgtap_sql,
                    sql_only,
                    upgrade_from,
                    benchmark_case,
                    benchmark_seconds,
                    trial,
                    {**options, "wait_mode": mode, "extension_first": bool(index % 2)},
                )
                trials.append(json.loads(trial.read_text()))
        result = dict(trials[0])
        result["fresh_cluster_trials"] = trials
        if benchmark_case == "B06":
            result["polling_comparison"] = trials[1]["extension"]
        Path(benchmark_output).write_text(json.dumps(result, indent=2) + "\n")
        return
    root = Path(tempfile.mkdtemp(prefix="pgra-"))
    sock = root / "s"
    sock.mkdir()
    data_parent = os.environ.get("PGRA_BENCH_DATA_DIR") if benchmark_case else None
    data = (
        Path(tempfile.mkdtemp(prefix="pgra-data-", dir=data_parent))
        if data_parent
        else root / "pg"
    )
    log = root / "postgres.log"
    tls = root / "tls"
    tls.mkdir()
    pg = Path(cmd("pg_config", "--bindir"))
    original_path = os.environ.get("PATH", "")
    tag = "pgra-" + secrets.token_hex(5)
    hosts = []
    relay = None
    healthy_link = None
    started = False
    net = False
    passwords = [secrets.token_urlsafe(16), secrets.token_urlsafe(16)]
    upgrade_peer = None
    upgrade_host = None
    # A legacy GUC may survive in the host configuration. An aged access time
    # also detects opens for reading on the Linux relatime fixture filesystem.
    old_file = root / "retired-credentials.json"
    old_file.write_text(
        json.dumps(
            {"credentials": {"b": {"username": "default", "password": passwords[1]}}}
        )
    )
    old_file.chmod(0o600)

    def arm_file_probe():
        os.utime(old_file, (946684800, old_file.stat().st_mtime))
        return old_file.stat().st_atime_ns

    file_probe = None
    file_stamp = arm_file_probe()

    server_environment = os.environ.copy()
    dns_hosts = root / "dns-hosts"
    dns_hosts.write_text(
        "127.0.0.1 localhost\n::1 localhost\n127.0.0.2 pgra-cache.invalid\n"
    )
    nss = next(iter(Path("/usr/lib").glob("*/libnss_wrapper.so")), None)
    if nss:
        server_environment["LD_PRELOAD"] = str(nss)
        server_environment["NSS_WRAPPER_HOSTS"] = str(dns_hosts)

    def pgctl(action):
        cmd(
            pg / "pg_ctl",
            "-D",
            data,
            "-l",
            log,
            "-w",
            action,
            *(["-m", "fast"] if action in ("stop", "restart") else []),
            env=server_environment,
        )

    def connect(db="queue", user="postgres", auto=True):
        return psycopg.connect(
            dbname=db,
            user=user,
            host=str(sock),
            port=5432,
            autocommit=auto,
            connect_timeout=3,
        )

    try:
        pg = installation(root, package, upgrade_from)
        os.environ["PATH"] = str(pg) + os.pathsep + original_path
        cmd(
            pg / "initdb",
            "-D",
            data,
            "-A",
            "trust",
            "-U",
            "postgres",
            "--no-locale",
            "-E",
            "UTF8",
        )

        def literal(x):
            return "'" + str(x).replace("'", "''") + "'"

        with (data / "postgresql.conf").open("a") as conf:
            for k, v in {
                "listen_addresses": "",
                "port": "5432",
                "unix_socket_directories": sock,
                "shared_preload_libraries": "pg_redis_async",
                "pg_redis_async.credentials_file": old_file,
                "log_parameter_max_length": 0,
                "log_parameter_max_length_on_error": 0,
                "pg_redis_async.databases": "",
                "max_prepared_transactions": "8",
                "max_worker_processes": "8",
                "log_min_messages": "warning",
                "max_connections": "220",
                "track_commit_timestamp": "on",
            }.items():
                conf.write(f"\n{k} = {literal(v)}\n")
        if not upgrade_from:
            file_probe = FileOpenProbe(old_file)
            file_stamp = arm_file_probe()
        pgctl("start")
        started = True
        with connect("postgres") as c:
            c.execute(
                "CREATE ROLE redis_async_sender NOLOGIN; CREATE ROLE app LOGIN; CREATE ROLE stranger LOGIN; CREATE ROLE redis_async_reader NOLOGIN; CREATE ROLE fixture_monitor LOGIN IN ROLE pg_monitor"
            )
        from review_followup import launcher_startup

        if upgrade_from:
            from upgrade import prepare, verify

            if not sql_only:
                host = tag + "-upgrade"
                cmd(
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    host,
                    "-p",
                    "127.0.0.1::6379",
                    image,
                    "redis-server",
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                    "--protected-mode",
                    "no",
                )
                upgrade_host = host
                port = int(cmd("docker", "port", host, "6379/tcp").split(":")[-1])
                upgrade_peer = Relay(port)
                until(
                    lambda: cmd("docker", "exec", host, "redis-cli", "PING") == "PONG"
                )

            previous = prepare(connect, pg, sock, upgrade_peer)
            pgctl("stop")
            library = next(
                path
                for path in package.rglob("pg_redis_async.*")
                if path.suffix in (".so", ".dylib")
            )
            # Replace only inside the private installation, while PG is stopped.
            private_library = next((root / "installation").rglob(library.name))
            shutil.copy2(library, private_library)
            extensions = next(
                (root / "installation").rglob("pg_redis_async.control")
            ).parent
            control_file = next(package.rglob("pg_redis_async.control"))
            for extension_file in control_file.parent.glob("pg_redis_async*"):
                shutil.copy2(extension_file, extensions / extension_file.name)
            file_probe = FileOpenProbe(old_file)
            file_stamp = arm_file_probe()
            pgctl("start")
            verify(pg, sock, connect, pgtap_sql, previous, upgrade_peer)
        # The released library has its own launcher behavior. Exercise the
        # current launcher's database-free contract after the offline swap.
        launcher_startup(connect)
        with connect("postgres") as c:
            c.execute("CREATE DATABASE contracts")
            contracts(pg, sock, pgtap_sql)
            c.execute("DROP DATABASE contracts")
            if sql_only:
                return
            c.execute("CREATE DATABASE queue")
        cmd("docker", "network", "create", tag)
        net = True
        cmd(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "2",
            "-subj",
            "/CN=fixture-ca",
            "-keyout",
            tls / "ca.key",
            "-out",
            tls / "ca.crt",
            stderr=subprocess.DEVNULL,
        )
        cmd(
            "openssl",
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=cache-a.test",
            "-keyout",
            tls / "server.key",
            "-out",
            tls / "server.csr",
            stderr=subprocess.DEVNULL,
        )
        (tls / "san").write_text(
            "subjectAltName=DNS:cache-a.test\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n"
        )
        cmd(
            "openssl",
            "x509",
            "-req",
            "-days",
            "2",
            "-in",
            tls / "server.csr",
            "-CA",
            tls / "ca.crt",
            "-CAkey",
            tls / "ca.key",
            "-CAcreateserial",
            "-extfile",
            tls / "san",
            "-out",
            tls / "server.crt",
            stderr=subprocess.DEVNULL,
        )
        (tls / "server.key").chmod(0o644)
        (tls / "client-san").write_text(
            "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n"
        )
        cmd(
            "openssl",
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=pgra-client",
            "-keyout",
            tls / "client.key",
            "-out",
            tls / "client.csr",
            stderr=subprocess.DEVNULL,
        )
        cmd(
            "openssl",
            "x509",
            "-req",
            "-days",
            "2",
            "-in",
            tls / "client.csr",
            "-CA",
            tls / "ca.crt",
            "-CAkey",
            tls / "ca.key",
            "-CAcreateserial",
            "-extfile",
            tls / "client-san",
            "-out",
            tls / "client.crt",
            stderr=subprocess.DEVNULL,
        )
        (tls / "issued").mkdir()
        (tls / "index").touch()
        (tls / "serial").write_text("1000\n")
        (tls / "ca.conf").write_text(
            f"[ca]\ndefault_ca=sign\n[sign]\ndatabase={tls}/index\nnew_certs_dir={tls}/issued\nserial={tls}/serial\ncertificate={tls}/ca.crt\nprivate_key={tls}/ca.key\ndefault_md=sha256\ndefault_days=2\npolicy=policy\n[policy]\ncommonName=supplied\n[client_ext]\nbasicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n"
        )
        cmd(
            "openssl",
            "ca",
            "-batch",
            "-config",
            tls / "ca.conf",
            "-extensions",
            "client_ext",
            "-notext",
            "-startdate",
            "20200101000000Z",
            "-enddate",
            "20200102000000Z",
            "-in",
            tls / "client.csr",
            "-out",
            tls / "expired-client.crt",
            stderr=subprocess.DEVNULL,
        )
        cmd(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "2",
            "-subj",
            "/CN=wrong-client",
            "-keyout",
            tls / "wrong-client.key",
            "-out",
            tls / "wrong-client.crt",
            stderr=subprocess.DEVNULL,
        )
        (tls / "ca.key").unlink()

        security_a = {
            "auth": "acl",
            "username": "default",
            "password": passwords[0],
            "ca_certificate": (tls / "ca.crt").read_text(),
        }
        security_b = {"auth": "acl", "username": "default", "password": passwords[1]}
        ports = []
        for i in range(2):
            name = f"{tag}-{i}"
            inner = 6380 if i == 0 else 6379
            ssl = (
                [
                    "--tls-port",
                    "6380",
                    "--tls-cert-file",
                    "/tls/server.crt",
                    "--tls-key-file",
                    "/tls/server.key",
                    "--tls-ca-cert-file",
                    "/tls/ca.crt",
                    "--tls-auth-clients",
                    "no",
                ]
                if i == 0
                else []
            )
            cmd(
                "docker",
                "create",
                "--name",
                name,
                "--network",
                tag,
                "--hostname",
                f"cache-{i}",
                "-p",
                f"127.0.0.1::{inner}",
                image if i == 0 else (image_b or image),
                "redis-server",
                "--requirepass",
                passwords[i],
                "--save",
                "",
                "--appendonly",
                "no",
                *ssl,
            )
            hosts.append(name)
            if i == 0:
                cmd("docker", "cp", tls, f"{name}:/tls")
            cmd("docker", "start", name)
            ports.append(
                int(cmd("docker", "port", name, f"{inner}/tcp").split(":")[-1])
            )

        def redis(i, *args, db=None, auth=True):
            return cmd(
                "docker",
                "exec",
                *(["-e", "REDISCLI_AUTH=" + passwords[i]] if auth else []),
                hosts[i],
                "redis-cli",
                "--raw",
                "-n",
                str(i + 2 if db is None else db),
                *args,
            )

        for i in range(2):
            until(lambda i=i: redis(i, "PING") == "PONG")
        assert (
            redis(0, "INFO", "server").split("run_id:")[1][:40]
            != redis(1, "INFO", "server").split("run_id:")[1][:40]
        )
        if benchmark_case:
            from benchmark_link import BenchmarkLink

            relay = BenchmarkLink(ports[1])
            healthy_link = BenchmarkLink(ports[0], tls=True)
        else:
            relay = Relay(ports[1])
            healthy_link = DelayLink(ports[0])
        c = connect()

        def q(sql, *p):
            return c.execute(sql, p or None).fetchone()[0]

        c.execute("CREATE EXTENSION pg_redis_async")
        add(
            c,
            "a",
            "localhost",
            security_a,
            port=healthy_link.port,
            db=2,
            tls_server_name="cache-a.test",
        )
        add(c, "b", "localhost", security_b, port=relay.port, db=3, tls_mode="disabled")
        c.execute(Path(__file__).with_name("consumer.sql").read_text())

        def enqueue(conn, t, k):
            return conn.execute(
                "SELECT (redis_async.enqueue(%s,'item',%s)).seq", (t, k)
            ).fetchone()[0]

        def status(t, n):
            return q(
                "SELECT status FROM redis_async.receipt_status(ARRAY[ROW(%s,%s)::redis_async.receipt])",
                t,
                n,
            )

        def wait(t, n, ms=15000):
            return q(
                "SELECT (redis_async.wait_synced(ARRAY[ROW(%s,%s)::redis_async.receipt],%s)).outcome",
                t,
                n,
                ms,
            )

        def configure_allow(names):
            c.execute("ALTER SYSTEM SET pg_redis_async.databases = " + literal(names))
            c.execute("SELECT pg_reload_conf()")

        def control(t, on):
            return q("SELECT redis_async.set_enabled(%s,%s)::text", t, on)

        def quiescent(token, ms=5000):
            return q(
                "SELECT (redis_async.wait_quiescent(%s::redis_async.control_token,%s)).outcome",
                token,
                ms,
            )

        def put(k, v):
            c.execute(
                "INSERT INTO demo.item VALUES(%s,%s) ON CONFLICT (k) DO UPDATE SET v=excluded.v",
                (k, v),
            )

        for i, t in enumerate("ab"):
            fence = q("SELECT fence_key FROM redis_async.stats(%s)", t)
            assert redis(i, "SET", fence, "0" * 20, "NX") == "OK"
            control(t, True)
        c.execute("SELECT redis_async.request_worker_start()")
        put("one", "first")
        a = enqueue(c, "a", "one")
        assert wait("a", a, 50) == "timeout"
        if not benchmark_case:
            log_position = log.stat().st_size
            c.execute(
                "CREATE ROLE fixture_private_reader NOLOGIN; GRANT SELECT(material) ON redis_async.destination_security TO fixture_private_reader; GRANT fixture_private_reader TO redis_async_sender"
            )
            configure_allow("queue")
            until(
                lambda: b"database qualification failed"
                in log.read_bytes()[log_position:]
            )
            assert status("a", a) == "pending"
            assert q("SELECT worker_pid IS NULL FROM redis_async.stats('a')")
            c.execute(
                "REVOKE fixture_private_reader FROM redis_async_sender; DROP OWNED BY fixture_private_reader; DROP ROLE fixture_private_reader"
            )
            c.execute("SELECT redis_async.request_worker_start()")
        configure_allow("queue")
        initial_wait = q(
            "SELECT to_jsonb(redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt],15000))",
            a,
        )
        assert initial_wait["outcome"] == "applied", initial_wait
        assert redis(0, "GET", "demo:one") == "first" and not redis(
            1, "GET", "demo:one"
        )
        print(
            "PASS inert installation, explicit targets, verified TLS/auth/select and exact wait",
            flush=True,
        )
        from review_followup import cumulative_statistics

        stats_worker = cumulative_statistics(
            c, q, require_autovacuum=not benchmark_case
        )
        if benchmark_case:
            from benchmarks import benchmark

            benchmark(
                benchmark_case,
                benchmark_seconds,
                benchmark_output,
                connect,
                c,
                redis,
                relay,
                enqueue,
                wait,
                healthy_link=healthy_link,
                pg=pg,
                payload_fingerprint={
                    str(path.relative_to(package)): hashlib.sha256(
                        path.read_bytes()
                    ).hexdigest()
                    for path in sorted(package.rglob("pg_redis_async*"))
                    if path.is_file()
                },
                **(benchmark_options or {}),
            )
            c.close()
            return
        from review_dispatch import (
            lifecycle,
            targeted_waits,
            live_fairness,
            dirty_lock_order,
        )

        targeted_waits(c, connect, q, enqueue, control, quiescent)
        live_fairness(c, q, enqueue, wait, redis, relay, control, quiescent)
        dirty_lock_order(connect, c, control, quiescent)
        lifecycle(connect)
        from pooling import pooling

        pooling(c, q, enqueue, wait, redis)
        from review_followup import autonomous_vacuum

        autonomous_vacuum(c, q, stats_worker)
        from review import (
            review,
            sql_faults_and_projection,
            managed_cache,
            many_databases,
        )

        from review import (
            real_infrastructure_errors,
            metadata_and_net_aborts,
            projection_diagnostics,
            mutual_tls,
        )

        review(c, connect, q, enqueue, wait, redis, relay, configure_allow)
        real_infrastructure_errors(c, q, enqueue, wait, redis)
        metadata_and_net_aborts(c, q, enqueue, wait, relay)
        sql_faults_and_projection(
            c, connect, q, enqueue, wait, redis, control, quiescent
        )
        managed_cache(c, q, enqueue, wait, redis, control, quiescent, security_b)
        projection_diagnostics(c, q, enqueue, wait, control, quiescent)
        mutual_tls(
            c, connect, q, enqueue, wait, redis, control, quiescent, security_a, tls
        )
        many_databases(c, connect, redis, relay, security_b)
        from review_followup import run as review_followup

        review_followup(
            c,
            connect,
            q,
            enqueue,
            wait,
            redis,
            relay,
            control,
            quiescent,
            security_b,
            dns_hosts,
            nss,
        )
        with connect(auto=False) as early:
            small = enqueue(early, "a", "one")
            big = enqueue(c, "a", "one")
            assert (
                small < big
                and wait("a", big) == "applied"
                and status("a", small) == "unknown"
            )
            early.commit()
            assert wait("a", small) == "applied"
        with connect(user="app", auto=False) as tx:
            own = enqueue(tx, "a", "one")
            tx.commit()
        with connect(user="app") as other:
            assert (
                other.execute(
                    "SELECT (redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt],5000)).outcome",
                    [own],
                ).fetchone()[0]
                == "applied"
            )
        print(
            "PASS out-of-order commits and pooled receipt waits",
            flush=True,
        )
        relay.online = False
        put("one", "partition")
        b = enqueue(c, "b", "one")
        a = enqueue(c, "a", "one")
        assert wait("a", a) == "applied" and wait("b", b, 100) == "timeout"
        combined = q(
            "SELECT to_jsonb(r) FROM redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt,('b',%s)::redis_async.receipt],20) r",
            a,
            b,
        )
        assert combined["outcome"] == "timeout" and {
            x["target"]: x["status"] for x in combined["items"]
        } == {"a": "applied", "b": "pending"}
        with connect() as bounded:
            bounded.execute("SET statement_timeout='80ms'")
            with rejected("statement timeout"):
                bounded.execute(
                    "SELECT redis_async.wait_synced(ARRAY[('b',%s)::redis_async.receipt],30000)",
                    [b],
                )
        assert redis(0, "GET", "demo:one") == "partition"
        assert (
            q("SELECT event_attempts FROM redis_async.outbox_active WHERE seq=%s", b)
            == 0
        )
        relay.online = True
        assert wait("b", b) == "applied" and redis(1, "GET", "demo:one") == "partition"
        for fault in ["lost_reply", "late_write"]:
            put("one", "old")
            relay.fault(fault)
            old = enqueue(c, "b", "one")
            assert relay.hit.wait(10)
            assert status("b", old) == "pending"
            if fault == "late_write":
                rotate(c, "b", {"auth": "password", "password": passwords[1]})
            put("one", fault)
            new = enqueue(c, "b", "one")
            assert wait("b", new) == "applied"
            relay.release.set()
            assert wait("b", old) == "applied"
            if fault == "late_write":
                assert relay.executed.wait(5)
            assert redis(1, "GET", "demo:one") == fault
        relay.fault("late_reply")
        delayed = enqueue(c, "b", "one")
        assert relay.hit.wait(5)
        rotate(c, "b", {**security_b, "password": "wrong-rotation"})
        until(lambda: q("SELECT error_code='auth' FROM redis_async.stats('b')"))
        relay.release.set()
        assert wait("b", delayed, 150) == "timeout"
        rotate(c, "b", security_b)
        assert wait("b", delayed) == "applied"
        put("rotation_proof", "new material")
        assert wait("b", enqueue(c, "b", "rotation_proof")) == "applied"
        assert redis(1, "GET", "demo:rotation_proof") == "new material"
        redis(1, "SCRIPT", "FLUSH")
        assert wait("b", enqueue(c, "b", "one")) == "applied"
        token = control("b", False)
        assert quiescent(token) == "quiescent"
        held = enqueue(c, "b", "one")
        assert wait("b", held, 100) == "timeout"
        control("b", True)
        assert quiescent(token) == "superseded" and wait("b", held) == "applied"
        print(
            "PASS target outage and idle recovery, lost replies, late writes, NOSCRIPT, pause/fence",
            flush=True,
        )
        # Use the real queue clock, accelerating only the poison backoff for this test.
        bad = enqueue(c, "b", "invalid")

        def poisoned():
            c.execute(
                "UPDATE redis_async.outbox_active SET next_attempt_at='-infinity' WHERE seq=%s AND state='retry'",
                [bad],
            )
            return status("b", bad) == "dead"

        until(poisoned)
        assert wait("b", bad) == "terminal"
        put("invalid", "repaired")
        c.execute("SELECT redis_async.replay_dead_letter('b',1)")
        assert wait("b", bad) == "applied"
        control("b", False)
        t = control("b", False)
        assert quiescent(t) == "quiescent"
        hold = enqueue(c, "b", "retire")
        assert (
            q(
                "SELECT redis_async.retire_receipts(ARRAY[('b',%s)::redis_async.receipt],'operator_cancelled')",
                hold,
            )
            == 1
        )
        assert status("b", hold) == "retired"
        c.execute(
            "SELECT demo.backdate_receipts(interval '8 days',ARRAY[%s]::bigint[])",
            [hold],
        )
        until(lambda: status("b", hold) == "unknown")
        control("b", True)
        aepoch = q("SELECT epoch FROM redis_async.stats('a')")
        assert not file_probe.opened()
        assert old_file.stat().st_atime_ns == file_stamp
        old_file.write_text(
            json.dumps(
                {
                    "credentials": {
                        "b": {"username": "default", "password": passwords[1]}
                    }
                }
            )
        )
        if file_probe.fd is not None:
            assert file_probe.opened()  # The fixture writer just opened the file.
        file_stamp = arm_file_probe()
        c.execute("SELECT pg_reload_conf()")
        rotate(c, "b", {**security_b, "password": "wrong-fixture-password"})
        until(lambda: q("SELECT error_code='auth' FROM redis_async.stats('b')"))
        assert q("SELECT epoch FROM redis_async.stats('a')") == aepoch
        rotate(c, "b", security_b)
        b = enqueue(c, "b", "one")
        assert wait("b", b) == "applied"
        print(
            "PASS poison/replay, retirement/expiry and database credential rotation",
            flush=True,
        )
        stop = q("SELECT redis_async.request_worker_stop()::text")
        assert (
            q("SELECT (redis_async.wait_worker_stopped(%s,5000)).outcome", stop)
            == "stopped"
        )
        put("one", "after restart")
        n = enqueue(c, "a", "one")
        c.close()
        pgctl("restart")
        c = connect()
        assert wait("a", n, 700) == "timeout"
        c.execute("SELECT redis_async.request_worker_start()")
        assert (
            wait("a", n) == "applied" and redis(0, "GET", "demo:one") == "after restart"
        )
        with rejected():
            c.execute("DROP EXTENSION pg_redis_async")
        print("PASS persistent stop/restart and guarded lifecycle", flush=True)
        from boundaries import exercise

        exercise(
            c,
            connect,
            enqueue,
            wait,
            status,
            redis,
            relay,
            control,
            quiescent,
            put,
            q,
            ports,
            security_a,
            security_b,
        )
        from identities import identities

        identities(
            c,
            connect,
            enqueue,
            wait,
            status,
            redis,
            relay,
            control,
            quiescent,
            put,
            q,
            security_b,
        )
        from cases import extra

        extra(
            c,
            connect,
            enqueue,
            wait,
            status,
            redis,
            relay,
            control,
            quiescent,
            put,
            q,
            configure_allow,
            pgctl,
            security_b,
        )
        assert old_file.stat().st_atime_ns == file_stamp
        assert not file_probe.opened()
        assert all(
            password not in log.read_text(errors="replace") for password in passwords
        )
        c.close()
    except BaseException:
        if started:
            try:
                with connect() as diagnostic:
                    diagnostic.execute("SET statement_timeout='1s'")
                    states = diagnostic.execute(
                        "SELECT target_name,pending,retry,dead,applied,retired,failures,error_code,generation,sealed,epoch,in_flight,worker_pid,limits->'pool',limits->'metrics' FROM redis_async.stats()"
                    ).fetchall()
                    workers = diagnostic.execute(
                        "SELECT pid,backend_type,state,wait_event_type,wait_event FROM pg_stat_activity WHERE backend_type LIKE 'pg_redis_async%'"
                    ).fetchall()
                    print(
                        "FAILURE aggregate target/worker diagnostics: "
                        + json.dumps(
                            {"targets": states, "workers": workers}, default=str
                        ),
                        flush=True,
                    )
            except Exception:
                pass
        for h in hosts:
            subprocess.run(["docker", "logs", "--tail", "5", h], check=False)
        if log.exists():
            print(
                "\n".join(log.read_text(errors="replace").splitlines()[-30:]),
                flush=True,
            )
        raise
    finally:
        if file_probe:
            file_probe.close()
        if upgrade_peer:
            upgrade_peer.close()
        if started:
            subprocess.run(
                [pg / "pg_ctl", "-D", data, "-m", "immediate", "-w", "stop"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        if relay:
            relay.close()
        if healthy_link:
            healthy_link.close()
        cleanup_hosts = hosts + ([upgrade_host] if upgrade_host else [])
        if cleanup_hosts:
            subprocess.run(
                ["docker", "rm", "-f", "-v", *cleanup_hosts],
                check=False,
                stdout=subprocess.DEVNULL,
            )
        if net:
            subprocess.run(
                ["docker", "network", "rm", tag], check=False, stdout=subprocess.DEVNULL
            )
        remove_fixture_tree(root)
        if data_parent:
            remove_fixture_tree(data)
        os.environ["PATH"] = original_path


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--package", required=True, type=Path)
    ap.add_argument("--redis-image", default="redis:8-alpine")
    ap.add_argument(
        "--redis-image-b",
        help="Independent B fixture version, e.g. redis:6.0.20-alpine",
    )
    ap.add_argument(
        "--sql-only", action="store_true", help="Run pgTAP without Docker or Redis"
    )
    ap.add_argument(
        "--pgtap-sql",
        type=Path,
        help="Built pgTAP SQL file when pgTAP is not installed in this PostgreSQL",
    )
    ap.add_argument(
        "--upgrade-from",
        type=Path,
        help="Released 0.0.2 package for the offline upgrade to the current destination schema",
    )
    ap.add_argument(
        "--benchmark-case", choices=["B01", "B02", "B03", "B04", "B05", "B06"]
    )
    ap.add_argument(
        "--benchmark-seconds",
        type=int,
        default=60,
        help="Seconds of load per phase. B03 caps every load phase at five seconds.",
    )
    ap.add_argument("--benchmark-output", default="benchmark.json")
    ap.add_argument("--benchmark-rtt-ms", type=float, default=0.5)
    ap.add_argument("--benchmark-writers", type=int)
    ap.add_argument(
        "--benchmark-offered-rate",
        type=int,
        help="Scheduled updates/s (B02) or tickets/s (B03) for load calibration",
    )
    ap.add_argument(
        "--benchmark-retention-hours",
        type=int,
        choices=[1, 24],
        default=1,
        help="B03 reference policy (hours). Both policies use a five-second expiry simulation.",
    )
    ap.add_argument(
        "--benchmark-retention-profile",
        action="store_true",
        help="Also profile indexed cleanup on a million seeded receipts under the B03 reference policy.",
    )
    ap.add_argument(
        "--benchmark-isolation",
        choices=["blackhole", "slow_projection"],
        default="blackhole",
    )
    ap.add_argument("--benchmark-no-baseline", action="store_true")
    ap.add_argument("--benchmark-hold-ms", type=int, default=500)
    ap.add_argument("--benchmark-healthy-rtt-ms", type=float, default=1.0)
    ap.add_argument(
        "--benchmark-execution-mode",
        choices=["native", "emulated", "unspecified"],
        default="unspecified",
    )
    ap.add_argument(
        "--benchmark-wait-mode", choices=["latch", "poll", "compare"], default="compare"
    )
    args = ap.parse_args()
    run(
        package=args.package.resolve(),
        image=args.redis_image,
        image_b=args.redis_image_b,
        pgtap_sql=args.pgtap_sql,
        sql_only=args.sql_only,
        upgrade_from=args.upgrade_from.resolve() if args.upgrade_from else None,
        benchmark_case=args.benchmark_case,
        benchmark_seconds=args.benchmark_seconds,
        benchmark_output=args.benchmark_output,
        benchmark_options={
            "rtt_ms": args.benchmark_rtt_ms,
            "writers": args.benchmark_writers,
            "offered_rate": args.benchmark_offered_rate,
            "retention_hours": args.benchmark_retention_hours,
            "retention_profile": args.benchmark_retention_profile,
            "isolation": args.benchmark_isolation,
            "baseline": not args.benchmark_no_baseline,
            "hold_ms": args.benchmark_hold_ms,
            "healthy_rtt_ms": args.benchmark_healthy_rtt_ms,
            "execution_mode": args.benchmark_execution_mode,
            "wait_mode": args.benchmark_wait_mode,
        },
    )
