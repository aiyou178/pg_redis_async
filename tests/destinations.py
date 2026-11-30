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
