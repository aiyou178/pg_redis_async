"""Physical Redis socket reuse, bounds, repair and independent pool rotation."""

from boundaries import eventually


def pooling(c, q, enqueue, wait, redis):
    def clients(index):
        # Exclude redis-cli's own CLIENT LIST connection. Redis 6 reports
        # cmd=client, while newer servers report cmd=client|list. Each fixture
        # is exclusive, so remaining DB-selected clients belong to the sender.
        rows = [
            dict(part.split("=", 1) for part in line.split())
            for line in redis(index, "CLIENT", "LIST").splitlines()
        ]
        return {
            row["id"]
            for row in rows
            if row.get("db") == str(2 + index)
            and row.get("cmd") not in ("client", "client|list")
        }

    c.execute("SELECT redis_async.set_target_pool('a',2,3)")
    c.execute("SELECT redis_async.set_target_pool('b',2,2)")
    eventually(lambda: 2 <= len(clients(0)) <= 3 and len(clients(1)) == 2)
    for _ in range(3):
        assert wait("a", enqueue(c, "a", "one")) == "applied"
        assert wait("b", enqueue(c, "b", "one")) == "applied"

    def filled():
        # Borrowing one of two idle sockets can refill a third socket up to
        # max=3. Sample stable IDs only after that valid min-idle refill ends.
        assert wait("a", enqueue(c, "a", "one")) == "applied"
        return len(clients(0)) == 3

    eventually(filled)
    a = clients(0)
    b = clients(1)
    epoch = q("SELECT epoch FROM redis_async.stats('a')")
    for _ in range(8):
        assert wait("a", enqueue(c, "a", "one")) == "applied"
        assert wait("b", enqueue(c, "b", "one")) == "applied"
        current_a, current_b = clients(0), clients(1)
        assert current_a == a and current_b == b, {
            "a_before": a,
            "a_after": current_a,
            "b_before": b,
            "b_after": current_b,
        }
    # A B-only resize must retire all old B sockets without changing A's epoch.
    c.execute("SELECT redis_async.set_target_pool('b',0,1)")
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    eventually(lambda: len(clients(1)) == 1 and not (clients(1) & b))
    assert q("SELECT epoch FROM redis_async.stats('a')") == epoch
    assert clients(0) == a
    # No enqueue/network job drives the runtime here. The sender must still
    # tick bb8's 60-second idle expiry and let a zero-minimum pool become empty.
    b_epoch = q("SELECT epoch FROM redis_async.stats('b')")
    eventually(lambda: len(clients(1)) == 0, seconds=75)
    assert wait("b", enqueue(c, "b", "one")) == "applied"
    assert q("SELECT epoch FROM redis_async.stats('b')") == b_epoch
    assert len(clients(1)) == 1
    assert q("SELECT epoch FROM redis_async.stats('a')") == epoch
    a = clients(0)
    assert 2 <= len(a) <= 3
    # Kill a real socket. Checkout/maintenance must replace it within the cap.
    victim = next(iter(a))
    assert redis(0, "CLIENT", "KILL", "ID", victim) == "1"
    assert wait("a", enqueue(c, "a", "one")) == "applied"
    eventually(lambda: victim not in clients(0) and 2 <= len(clients(0)) <= 3)
    c.execute("SELECT redis_async.set_target_pool('b',2,2)")
    eventually(lambda: len(clients(1)) == 2)
    print(
        "PASS per-target physical pools, socket reuse, min/max bounds, zero minimum, idle expiry without enqueue, resize and repair",
        flush=True,
    )
