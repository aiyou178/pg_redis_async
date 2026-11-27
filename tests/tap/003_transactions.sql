-- Assert after rollback boundaries so pgTAP's own bookkeeping is not rolled back.
SELECT plan(20);
BEGIN;
SELECT (redis_async.enqueue('a','item','outer')).seq AS outer_seq \gset
SAVEPOINT cut;
SELECT (redis_async.enqueue('b','item','inner')).seq AS inner_seq \gset
ROLLBACK TO cut;
SELECT cardinality(redis_async.transaction_receipts(ARRAY['a','b'])) AS collected \gset
COMMIT;
SELECT is(:collected::integer, 1, 'rollback to savepoint removes only its receipts');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:outer_seq)::redis_async.receipt])), 'pending', 'outer receipt survives commit');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('b',:inner_seq)::redis_async.receipt])), 'unknown', 'rolled-back receipt is unknown');
SELECT is(cardinality(redis_async.transaction_receipts(ARRAY['a','b'])), 0, 'collector is cleared after commit');
BEGIN;
SELECT (redis_async.enqueue('a','item','rollback')).seq AS rollback_seq \gset
ROLLBACK;
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:rollback_seq)::redis_async.receipt])), 'unknown', 'top-level rollback removes its receipt');
BEGIN;
SELECT (redis_async.enqueue('a','item','nested_outer')).seq AS nested_outer \gset
SAVEPOINT outermost;
SAVEPOINT innermost;
SELECT (redis_async.enqueue('b','item','nested_inner')).seq AS nested_inner \gset
RELEASE innermost;
ROLLBACK TO outermost;
COMMIT;
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:nested_outer)::redis_async.receipt])), 'pending', 'nested rollback preserves the top-level receipt');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('b',:nested_inner)::redis_async.receipt])), 'unknown', 'released child is still undone by outer savepoint rollback');
BEGIN;
SAVEPOINT released;
SELECT (redis_async.enqueue('b','item','released')).seq AS released_seq \gset
RELEASE released;
ROLLBACK;
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('b',:released_seq)::redis_async.receipt])), 'unknown', 'release does not survive top-level rollback');
BEGIN;
SELECT (redis_async.enqueue('a','item','wait_before_commit')).seq AS own_seq \gset
SELECT throws_ok(format('SELECT redis_async.wait_synced(ARRAY[(''a'',%s)::redis_async.receipt],0)',:own_seq), 'P0001', 'commit the enqueue transaction before waiting', 'waiting inside the enqueue transaction is rejected');
COMMIT;
SELECT is((redis_async.wait_synced(ARRAY[('a',:own_seq)::redis_async.receipt],0)).outcome, 'timeout', 'committed pending receipt returns timeout');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:own_seq)::redis_async.receipt])), 'pending', 'wait timeout does not cancel the obligation');
SELECT is((SELECT count(*) FROM redis_async.receipt_status(ARRAY[('a',:own_seq)::redis_async.receipt,('a',:own_seq)::redis_async.receipt])), 1::bigint, 'duplicate input tickets are returned once');
BEGIN;
SELECT (redis_async.enqueue('b','item','prepare')).seq AS prepare_seq \gset
\set ON_ERROR_STOP off
PREPARE TRANSACTION 'pgra_tap_unsupported';
\set prepare_state :SQLSTATE
\set prepare_message :LAST_ERROR_MESSAGE
\set ON_ERROR_STOP on
ROLLBACK;
SELECT is(:'prepare_state'::text, 'XX000', 'native PREPARE is rejected by the extension callback');
SELECT alike(:'prepare_message'::text, '%does not support PREPARE%', 'PREPARE rejection identifies the unsupported contract');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('b',:prepare_seq)::redis_async.receipt])), 'unknown', 'rejected prepare leaves no receipt');
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT throws_ok($$SELECT redis_async.wait_synced(ARRAY[('a',1)::redis_async.receipt],0)$$, 'P0001', 'wait requires READ COMMITTED and timeout 0..30000 ms', 'wait rejects a fixed transaction snapshot');
COMMIT;
SELECT throws_ok($$SELECT redis_async.wait_synced('{}')$$, '22023', NULL, 'empty ticket sets are rejected');
SELECT throws_ok($$SELECT redis_async.wait_synced(ARRAY[('missing',1)::redis_async.receipt],0)$$, '22023', NULL, 'unknown target is an invalid receipt, with no fallback');
SELECT throws_ok($$SELECT redis_async.wait_synced(ARRAY[('a',1)::redis_async.receipt],30001)$$, 'P0001', NULL, 'wait duration is bounded');
SELECT is((redis_async.wait_synced(ARRAY[('a',9223372036854775807)::redis_async.receipt],0)).outcome, 'terminal', 'unknown receipt is terminal rather than a timeout');
SELECT * FROM finish();
