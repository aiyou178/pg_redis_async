"""Private PostgreSQL installation and standard pgTAP execution."""

import concurrent.futures
from datetime import datetime, timedelta, timezone
import errno
import shlex
import shutil
import subprocess
import time
from pathlib import Path

import psycopg


def remove_fixture_tree(path):
    """Remove a disposable directory even if a host indexer adds a file during cleanup."""
    for attempt in range(3):
        try:
            shutil.rmtree(path)
            return
        except OSError as error:
            if error.errno != errno.ENOTEMPTY or attempt == 2:
                raise
            time.sleep(0.05)


def installation(root, package, previous=None):
    # Preserve the compiled bin/share/lib relative layout. PG15–17 have no
    # extension_control_path; relocation keeps tests away from the host install.
    paths = {
        name: Path(
            subprocess.check_output(["pg_config", "--" + name], text=True).strip()
        )
        for name in ("bindir", "sharedir", "pkglibdir")
    }
    private = {
        name: root / "installation" / path.relative_to(path.anchor)
        for name, path in paths.items()
    }
    for name, source in paths.items():
        # Homebrew's shared files are links into its Cellar. Materialize them so
        # the relocated installation has no links back into the host install.
        shutil.copytree(source, private[name], symlinks=False)
    control = next(package.rglob("pg_redis_async.control"))
    extensions = private["sharedir"] / "extension"
    extensions.mkdir(exist_ok=True)
    for source in control.parent.glob("pg_redis_async*"):
        shutil.copy2(source, extensions / source.name)
    if previous:
        for source in next(previous.rglob("pg_redis_async.control")).parent.glob(
            "pg_redis_async--*.sql"
        ):
            shutil.copy2(source, extensions / source.name)
    library = next(
        path
        for path in (previous or package).rglob("pg_redis_async.*")
        if path.suffix in (".so", ".dylib")
    )
    shutil.copy2(library, private["pkglibdir"] / library.name)
    return private["bindir"]


def contracts(pg, socket, pgtap_sql=None):
    tests = Path(__file__).parent
    options = dict(user="postgres", host=str(socket), port=5432, autocommit=True)
    failures = []
    with psycopg.connect(dbname="postgres", **options) as admin:
        for index, file in enumerate(sorted(tests.glob("tap/*.sql"))):
            # Transaction/lifecycle cases intentionally COMMIT. Give each file
            # a fresh database so receipts, retired targets and limits cannot
            # change another file's capacity or state-machine preconditions.
            if index:
                admin.execute("DROP DATABASE contracts")
                admin.execute("CREATE DATABASE contracts")
            with psycopg.connect(dbname="contracts", **options) as connection:
                connection.execute("CREATE EXTENSION pg_redis_async")
                if pgtap_sql:
                    connection.execute(pgtap_sql.read_text())
                else:
                    connection.execute("CREATE EXTENSION pgtap")
                for target in ("a", "b"):
                    connection.execute(
                        "SELECT redis_async.configure_target(%s,%s)",
                        (target, f"tap-{target}.invalid"),
                    )
                connection.execute((tests / "consumer.sql").read_text())
            try:
                tap(pg, socket, "contracts", [file])
            except subprocess.CalledProcessError:
                failures.append(file.name)
    if failures:
        raise RuntimeError("pgTAP failed: " + ", ".join(failures))
    receipt_partition_visibility(options)


def receipt_partition_visibility(options):
    """A parked waiter must see a proof in a newly attached UTC partition."""
    with (
        psycopg.connect(dbname="contracts", **options) as waiting,
        psycopg.connect(dbname="contracts", **options) as completing,
        concurrent.futures.ThreadPoolExecutor(1) as executor,
    ):
        for index in range(8):
            seq = completing.execute(
                "SELECT (redis_async.enqueue('a','item',%s)).seq",
                (f"partition_visibility_{index}",),
            ).fetchone()[0]
            assert (
                waiting.execute(
                    "SELECT status FROM redis_async.receipt_status(ARRAY[('a',%s)::redis_async.receipt])",
                    (seq,),
                ).fetchone()[0]
                == "pending"
            )

            def wait(ticket):
                return waiting.execute(
                    "SELECT to_jsonb(redis_async.wait_synced(ARRAY[('a',%s)::redis_async.receipt],5000))",
                    (ticket,),
                ).fetchone()[0]

            future = executor.submit(wait, seq)
            deadline = time.monotonic() + 3
            parked = False
            while time.monotonic() < deadline:
                parked = completing.execute(
                    "SELECT wait_event_type='Extension' FROM pg_stat_activity WHERE pid=%s",
                    (waiting.info.backend_pid,),
                ).fetchone()[0]
                if parked:
                    break
                time.sleep(0.001)
            assert parked, "receipt waiter never reached its pending latch"
            # Each completion publishes a previously absent partition. The
            # first case also starts with an entirely empty partition tree.
            at = datetime(2040, 1, 1, tzinfo=timezone.utc) + timedelta(days=index)
            assert (
                completing.execute(
                    "SELECT redis_async._finish_at('a',ARRAY[%s]::bigint[],'applied',NULL,%s)",
                    (seq, at),
                ).fetchone()[0]
                == 1
            )
            result = future.result(6)
            assert result["outcome"] == "applied", result
            assert result["items"][0]["target"] == "a", result
            assert result["items"][0]["seq"] == seq, result
    print(
        "PASS parked receipt lookup across eight concurrent partition publications",
        flush=True,
    )


def tap(pg, socket, database, files):
    # Use Perl's official TAP harness, not a Python TAP/assertion implementation.
    runner = shlex.join(
        [
            str(pg / "psql"),
            "-XAtq",
            "--set=ON_ERROR_STOP=1",
            "--host=" + str(socket),
            "--username=postgres",
            "--port=5432",
            "--dbname=" + database,
            "--file",
        ]
    )
    subprocess.run(
        ["prove", "--verbose", "--exec", runner, *files],
        check=True,
    )
    print("PASS pgTAP SQL contracts", flush=True)
