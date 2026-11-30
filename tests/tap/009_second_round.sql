-- R20/R21 SQL requirements. Run only through the disposable harness.
BEGIN;
SELECT no_plan();
SELECT redis_async._quota_init() \gset
SELECT (redis_async._shared_capacity()->>'database_quota_scopes_used')::int AS scopes \gset
SAVEPOINT scope_created;
SELECT redis_async.add_destination('rolled_scope','{"host":"rolled-scope.invalid","security":{"auth":"none"}}') \gset
SELECT is((redis_async._shared_capacity()->>'database_quota_scopes_used')::int,:scopes+1,'a new target owns one provisional quota scope');
SELECT ok(redis_async._quota_ready('rolled_scope'),'same-transaction admission can use the initialized scope');
ROLLBACK TO scope_created;
SELECT is((redis_async._shared_capacity()->>'database_quota_scopes_used')::int,:scopes,'savepoint abort reclaims the provisional scope');
DO $$
BEGIN
 FOR i IN 1..64 LOOP
  BEGIN
   PERFORM redis_async.add_destination('scope_abort_'||i,jsonb_build_object('host','scope-abort-'||i||'.invalid','security','{"auth":"none"}'::jsonb));
   RAISE EXCEPTION 'scope rollback fixture' USING ERRCODE='ZX001';
  EXCEPTION WHEN SQLSTATE 'ZX001' THEN NULL;
  END;
 END LOOP;
END
$$;
SELECT is((redis_async._shared_capacity()->>'database_quota_scopes_used')::int,:scopes,'repeated aborted names do not consume shared quota capacity');
SELECT redis_async.add_destination('ledger','{"host":"ledger.invalid","security":{"auth":"none"}}') \gset
SELECT redis_async.register_projector('ledger','v1','demo.item_v1(text,jsonb)') \gset
SELECT redis_async.configure_projector_policy('ledger',ARRAY[session_user]::regrole[],ARRAY['ledger'],ARRAY['demo:']) \gset
SELECT redis_async.activate_projector('ledger','v1') \gset
SELECT throws_ok($$SELECT redis_async.configure_limits('{"terminal_bytes":1}','ledger')$$,'P0001','terminal_bytes must be at least 256','one-byte terminal capacity is rejected');
SELECT throws_ok($$SELECT redis_async.configure_limits('{"terminal_bytes":255}','ledger')$$,'P0001','terminal_bytes must be at least 256','truncation to zero terminal rows is rejected');
SELECT lives_ok($$SELECT redis_async.configure_limits('{"terminal_bytes":256}','ledger')$$,'one full estimated terminal row is valid');
SELECT throws_ok($$UPDATE redis_async.quota_policy SET terminal_bytes=255 WHERE scope='ledger'$$,'23514',NULL,'storage independently enforces the minimum');
SELECT redis_async.configure_limits('{"terminal_bytes":25600}','ledger') \gset
SELECT redis_async.enqueue_batch('ledger','ledger',ARRAY['one','two','three']) AS batch \gset
SELECT redis_async._finish_at('ledger',ARRAY(SELECT x.seq FROM unnest(:'batch'::redis_async.receipt[])x),'applied',NULL,'2041-01-01 12:00:00+00') \gset
SELECT is((SELECT applied FROM redis_async.terminal_partition_inserts WHERE target='ledger' AND day='2041-01-01'),3::bigint,'ACKs aggregate in the insertion ledger');
SELECT is((SELECT relkind::text FROM pg_class WHERE oid='redis_async.terminal_partition_counts'::regclass),'v','net terminal accounting is a view over independent streams');
SAVEPOINT ledger_rollback;
UPDATE redis_async.receipt_terminal SET state='retired' WHERE target='ledger' AND seq=((:'batch'::redis_async.receipt[])[1]).seq;
SELECT is((SELECT applied FROM redis_async.terminal_partition_counts WHERE target='ledger' AND day='2041-01-01'),2::bigint,'state changes subtract the old class through the deletion stream');
SELECT is((SELECT retired FROM redis_async.terminal_partition_counts WHERE target='ledger' AND day='2041-01-01'),1::bigint,'state changes add the new class independently');
DELETE FROM redis_async.receipt_terminal WHERE target='ledger' AND seq=((:'batch'::redis_async.receipt[])[2]).seq;
SELECT is((SELECT applied+retired FROM redis_async.terminal_partition_counts WHERE target='ledger' AND day='2041-01-01'),2::bigint,'deleting a proof changes the net count');
SELECT is((SELECT count(*) FROM redis_async.terminal_partition_deletes WHERE target='ledger' AND day='2041-01-01'),1::bigint,'one backend reuses its fixed slot across deletion statements');
SELECT is((SELECT writer FROM redis_async.terminal_partition_deletes WHERE target='ledger' AND day='2041-01-01'),redis_async._ledger_slot(),'ledger writer is a PostgreSQL process slot');
ROLLBACK TO ledger_rollback;
SELECT is((SELECT applied FROM redis_async.terminal_partition_counts WHERE target='ledger' AND day='2041-01-01'),3::bigint,'savepoint rollback restores both ledger streams');
SELECT is((SELECT count(*) FROM redis_async.terminal_partition_deletes WHERE target='ledger' AND day='2041-01-01'),0::bigint,'rolled-back deletions leave no debit ledger row');
SELECT ok(NOT EXISTS(SELECT FROM pg_extension,unnest(extconfig)c WHERE extname='pg_redis_async' AND c=ANY(ARRAY['redis_async.terminal_partition_inserts'::regclass,'redis_async.terminal_partition_deletes'::regclass])),'neither runtime ledger stream is dumped as portable configuration');
SELECT ok(NOT has_function_privilege('app','redis_async._quota_scope_created(text)','EXECUTE'),'scope ownership is an internal admin entry point');
SELECT * FROM finish();
ROLLBACK;
