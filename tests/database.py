"""Private PostgreSQL installation and standard pgTAP execution."""

import shlex
import shutil
import subprocess
from pathlib import Path

import psycopg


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
