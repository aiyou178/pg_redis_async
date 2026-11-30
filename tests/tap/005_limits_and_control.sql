SELECT plan(19);
BEGIN;
SELECT redis_async.configure_limits('{"active_rows":2}','b') \gset
SELECT throws_ok($$SELECT redis_async.enqueue_batch('b','item',ARRAY['one','two','three'])$$, '53000', NULL, 'batch exceeding target capacity fails atomically');
SELECT is((SELECT count(*) FROM redis_async.outbox_active WHERE target='b'), 0::bigint, 'rejected batch leaves no partial queue rows');
SELECT is((SELECT sum(active)::bigint FROM redis_async.budget WHERE scope='b'), 0::bigint, 'rejected batch releases its reservations');
SELECT is(cardinality(redis_async.transaction_receipts(ARRAY['b'])), 0, 'rejected batch leaves no collected receipts');
SELECT lives_ok($$SELECT redis_async.enqueue_batch('b','item',ARRAY['one','two'])$$, 'exact target capacity can be admitted');
SELECT is((SELECT count(*) FROM redis_async.outbox_active WHERE target='b'), 2::bigint, 'both admitted receipts exist');
SELECT throws_ok($$SELECT redis_async.enqueue('b','item','overflow')$$, '53000', NULL, 'capacity cannot be silently exceeded');
SELECT throws_ok($$SELECT redis_async.retire_target('b','test_complete')$$, 'P0001', 'target has outstanding receipts', 'target retirement preserves outstanding obligations');
SELECT array_agg((target,seq)::redis_async.receipt)::text AS tickets FROM redis_async.outbox_active WHERE target='b' \gset
SELECT throws_ok(format('SELECT redis_async.retire_receipts(%L::redis_async.receipt[],''invalid reason'')',:'tickets'), 'P0001', 'use a short audit reason code', 'retirement requires an audit reason');
SELECT is(redis_async.retire_receipts(:'tickets'::redis_async.receipt[],'operator_cancelled'), 2, 'paused target receipts can be explicitly retired');
SELECT ok((SELECT bool_and(status='retired' AND reason='operator_cancelled') FROM redis_async.receipt_status(:'tickets'::redis_async.receipt[])), 'retired receipts retain their exact identity and reason');
SELECT lives_ok($$SELECT redis_async.retire_target('b','test_complete')$$, 'empty paused target can be retired');
SELECT throws_ok($$SELECT redis_async.set_enabled('b',true)$$, 'P0001', 'unknown or retired target', 'retired target cannot be revived');
COMMIT;
BEGIN;
SELECT redis_async.set_enabled('a',false)::text AS paused \gset
SELECT throws_ok(format('SELECT redis_async.wait_quiescent(%L,0)',:'paused'), 'P0001', 'commit a matching pause/stop request first', 'pause confirmation must follow commit');
COMMIT;
SELECT is((redis_async.wait_quiescent(:'paused',0)).outcome, 'quiescent', 'already sealed target stays paused without a sender');
SELECT redis_async.set_enabled('a',true) \gset
SELECT is((redis_async.wait_quiescent(:'paused',0)).outcome, 'superseded', 'new control generation supersedes an old token');
SELECT redis_async.request_worker_stop()::text AS stopped \gset
SELECT is((SELECT desired FROM redis_async.database_control), 'stopped', 'worker stop is durable SQL state');
SELECT throws_ok($$SELECT redis_async.set_database_delivery(true)$$, 'P0001', 'use request_worker_start', 'stopped database requires an explicit start');
SELECT redis_async.request_worker_start() \gset
SELECT is((redis_async.wait_worker_stopped(:'stopped',0)).outcome, 'superseded', 'start supersedes the previous stop request');
SELECT * FROM finish();
