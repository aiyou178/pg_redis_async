BEGIN;
SELECT no_plan();
SELECT is((SELECT array_agg(c::regclass::text ORDER BY c::regclass::text) FROM pg_extension,unnest(extconfig)c WHERE extname='pg_redis_async'),ARRAY['redis_async.access_policy','redis_async.policy','redis_async.projector','redis_async.projector_version','redis_async.quota_policy','redis_async.retention_policy','redis_async.script','redis_async.security_policy','redis_async.target'],'logical dump includes exactly portable configuration');
SELECT redis_async.add_destination('accounting','{"host":"accounting.invalid","security":{"auth":"none"}}') \gset
SELECT ok(redis_async._quota_ready('accounting'),'configuration initializes a new scope before business DML');
SELECT is((SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid() AND relation IN('redis_async.outbox_active'::regclass,'redis_async.dirty_set'::regclass,'redis_async.receipt_terminal'::regclass) AND mode='ShareRowExclusiveLock'),0::bigint,'initialization holds no transaction-long queue write barrier');
SELECT redis_async.register_projector('accounting','v1','demo.item_v1(text,jsonb)') \gset
SELECT redis_async.configure_projector_policy('accounting',ARRAY[session_user]::regrole[],ARRAY['accounting'],ARRAY['demo:']) \gset
SELECT redis_async.activate_projector('accounting','v1') \gset
SAVEPOINT bulk_accounting;
SELECT redis_async.enqueue_batch('accounting','accounting',ARRAY(SELECT 'bulk_'||n FROM generate_series(1,128)n)) AS batch \gset
SELECT redis_async._finish_at('accounting',ARRAY(SELECT x.seq FROM unnest(:'batch'::redis_async.receipt[])x),'applied',NULL,'2040-01-01 23:59:59.999999+00') \gset
SELECT is((SELECT applied FROM redis_async.terminal_partition_counts WHERE day='2040-01-01' AND target='accounting'),128::bigint,'bulk insert aggregates the terminal ledger');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='accounting' AND terminal_at='2040-01-01 23:59:59.999999+00'),128::bigint,'the ensured partition and inserted timestamp match');
SELECT is((SELECT applied FROM redis_async.stats('accounting')),128::bigint,'atomic states include actual statement changes');
ROLLBACK TO bulk_accounting;
SELECT is((SELECT applied FROM redis_async.stats('accounting')),0::bigint,'savepoint rollback restores bulk state accounting');
SELECT is((SELECT active_bytes FROM redis_async.stats('accounting')),0::bigint,'savepoint rollback releases all reservations');
SELECT redis_async.set_target_options('accounting','{"fence_mode":"auto_bootstrap_cache"}') \gset
SELECT redis_async._epoch(jsonb_build_object('t','accounting','g',generation)) FROM redis_async.runtime WHERE target='accounting' \gset
SELECT ok(NOT (SELECT resync_required FROM redis_async.runtime WHERE target='accounting'),'epoch allocation alone never reports cache loss');
UPDATE redis_async.runtime SET writer_epoch=1 WHERE target='accounting';
SELECT redis_async._connected(jsonb_build_object('t','accounting','g',generation,'epoch',epoch,'bootstrap_witness','cold-1')) FROM redis_async.runtime WHERE target='accounting' \gset
SELECT ok((SELECT resync_required FROM redis_async.runtime WHERE target='accounting'),'first observed bootstrap of a used target requires rebuilding');
UPDATE redis_async.runtime SET resync_required=false WHERE target='accounting';
SELECT redis_async._connected(jsonb_build_object('t','accounting','g',generation,'epoch',epoch,'bootstrap_witness','cold-1')) FROM redis_async.runtime WHERE target='accounting' \gset
SELECT ok(NOT (SELECT resync_required FROM redis_async.runtime WHERE target='accounting'),'reobserving an acknowledged witness does not reopen the circuit');
SELECT redis_async._connected(jsonb_build_object('t','accounting','g',generation,'epoch',epoch,'bootstrap_witness','cold-2')) FROM redis_async.runtime WHERE target='accounting' \gset
SELECT ok((SELECT resync_required FROM redis_async.runtime WHERE target='accounting'),'a new bootstrap witness is a new cold event');
SELECT is((SELECT metrics->>'cache_cold_events_total' FROM redis_async.runtime WHERE target='accounting'),'2','cold witnesses are durably deduplicated');
SELECT throws_ok($$SELECT redis_async.set_target_options('accounting',NULL)$$,'P0001',NULL,'NULL options are rejected');
SELECT throws_ok($$SELECT redis_async.configure_limits(NULL)$$,'P0001',NULL,'NULL capacity is rejected');
SELECT * FROM finish();
ROLLBACK;
