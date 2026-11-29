-- R01/R08 and the SQL portions of F02/F09/F10/F12/F14. Requirements only;
-- execution is delegated to the disposable-cluster harness.
BEGIN;
SELECT no_plan();
SELECT is((SELECT schema_abi FROM redis_async.database_control),2,'worker qualification uses schema ABI');
SET SESSION AUTHORIZATION redis_async_sender;
SELECT is((redis_async._settings()->>'schema_abi')::integer,2,'the restricted sender can qualify through its definer configuration API');
SELECT throws_ok($$SELECT schema_abi FROM redis_async.database_control$$,'42501',NULL,'sender qualification does not grant direct control-table access');
RESET SESSION AUTHORIZATION;
SELECT is((SELECT relkind::text FROM pg_class WHERE oid='redis_async.receipt_terminal'::regclass),'p','terminal history uses time partitions');
SELECT is((SELECT pg_typeof(roles)::text FROM redis_async.policy LIMIT 1),'text[]','role policies survive dumps as names');
SELECT is((SELECT relkind::text FROM pg_class WHERE oid='redis_async.budget'::regclass),'v','budget is monitoring only, no MVCC escrow');
SELECT redis_async.configure_target('review','UPPER.invalid') \gset
SELECT is((SELECT server_name FROM redis_async.target WHERE name='review'),'upper.invalid','default TLS name is normalized');
SELECT redis_async.set_target_pool('review',2,4) \gset
SELECT ok((SELECT sealed=generation FROM redis_async.runtime WHERE target='review'),'pool change preserves an already safe seal');
SELECT redis_async.rotate_target_security('review',NULL,NULL) \gset
SELECT ok((SELECT sealed=generation FROM redis_async.runtime WHERE target='review'),'security rotation preserves an already safe seal');
SELECT redis_async._secret(jsonb_build_object('t','review','g',generation,'digest','fixture')) FROM redis_async.runtime WHERE target='review' \gset
SELECT ok((SELECT sealed=generation FROM redis_async.runtime WHERE target='review'),'credential digest change preserves a safe seal');
SELECT redis_async.set_target_options('review','{"max_inflight_batches":3,"eviction_check":"best_effort","fence_mode":"auto_bootstrap_cache"}') \gset
SELECT is((SELECT max_inflight_batches FROM redis_async.target WHERE name='review'),3,'bounded concurrency is configurable');
SELECT throws_ok($$SELECT redis_async.set_target_options('review','{"max_inflight_batches":5}')$$,'23514',NULL,'concurrency cannot exceed physical pool size');
SELECT throws_ok($$SELECT redis_async.set_target_options('review','{"unknown":1}')$$,'P0001',NULL,'unknown options rejected');
SELECT throws_ok($$SELECT redis_async.set_target_options('review','{"command_timeout_ms":0}')$$,'23514',NULL,'timeouts are bounded');
CREATE FUNCTION demo.review_v1(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT '{"operations":[],"noop":true}'::jsonb$$;
CREATE FUNCTION demo.review_v2(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE SET search_path=pg_catalog AS $$SELECT '{"operations":[],"noop":true}'::jsonb$$;
SELECT redis_async.register_projector('review','v1','demo.review_v1(text,jsonb)') \gset
SELECT redis_async.register_projector('review','v2','demo.review_v2(text,jsonb)') \gset
SELECT redis_async.configure_projector_policy('review',ARRAY[session_user]::regrole[],ARRAY['review'],ARRAY['demo:']) \gset
SELECT redis_async.activate_projector('review','v1') \gset
SELECT (redis_async.enqueue('review','review','revision')).seq AS old_seq \gset
UPDATE redis_async.outbox_active SET state='dead' WHERE target='review' AND seq=:old_seq;
SELECT redis_async.activate_projector('review','v2') \gset
SELECT (redis_async.enqueue('review','review','revision')).seq AS new_seq \gset
SELECT redis_async.set_enabled('review',true) \gset
SELECT redis_async.set_database_delivery(true) \gset
SELECT is((SELECT redis_async._take_batch(jsonb_build_object('t','review','g',generation))->0->'ids' FROM redis_async.runtime WHERE target='review'),jsonb_build_array(:new_seq::bigint),'R01 dead older revision does not block a new revision');
SELECT is(redis_async.replay_dead_letter('review'),0,'obsolete dead revisions cannot overwrite a newer activation');
SELECT redis_async.mark_dirty_batch('review','review',ARRAY['hot','hot','other']) \gset
SELECT is((SELECT count(*) FROM redis_async.dirty_set WHERE target='review'),2::bigint,'dirty cardinality counts distinct keys');
SELECT count(*) AS receipts_before FROM redis_async.receipt_terminal \gset
SELECT dirty_gen AS taken_gen FROM redis_async.dirty_set WHERE target='review' AND logical_key='hot' \gset
SELECT redis_async.mark_dirty('review','review','hot') \gset
SELECT is((SELECT dirty_gen FROM redis_async.dirty_set WHERE target='review' AND logical_key='hot'),:taken_gen::bigint+1,'dirty update advances generation');
SELECT redis_async._result_batch(jsonb_build_object('t','review','g',generation,'epoch',epoch,'units',jsonb_build_array(jsonb_build_object('work',jsonb_build_object('ids','[]'::jsonb,'projector','review','key','hot','dirty_gen',:taken_gen::bigint),'noop',true)))) FROM redis_async.runtime WHERE target='review' \gset
SELECT is((SELECT count(*) FROM redis_async.dirty_set WHERE target='review' AND logical_key='hot'),1::bigint,'stale completion cannot delete a concurrent dirty update');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal),:receipts_before::bigint,'dirty mode produces no terminal receipts');
SAVEPOINT dirty_rollback;
SELECT redis_async.mark_dirty('review','review','rollback') \gset
ROLLBACK TO dirty_rollback;
SELECT is((SELECT count(*) FROM redis_async.dirty_set WHERE logical_key='rollback'),0::bigint,'dirty writes follow savepoint rollback');
SELECT redis_async.set_enabled('review',false) \gset
-- Synthetic worker has never received a writer grant; offline stop seals in SQL.
SELECT redis_async.request_worker_stop() \gset
SELECT ok((SELECT sealed=generation FROM redis_async.database_control),'R08 no-writer stop seals without a running worker');
SELECT redis_async.configure_limits('{"active_rows":4}','review') \gset
SELECT redis_async.set_overflow_policy('review','fail_open_resync') \gset
SELECT is(cardinality(redis_async.enqueue_batch('review','review',ARRAY['overflow1','overflow2'])),0,'fail-open explicitly returns no receipts');
SELECT ok((SELECT (limits->>'resync_required')::boolean FROM redis_async.stats('review')),'omitted work records a durable resync requirement');
SELECT is((SELECT count(*) FROM redis_async.outbox_active WHERE logical_key LIKE 'overflow%'),0::bigint,'fail-open never fabricates an applied ticket');
SELECT ok(NOT (redis_async.database_stats() ? 'allowlist'),'monitoring does not disclose the cluster allowlist');
SELECT ok(NOT has_table_privilege('pg_monitor','redis_async.dead_letter_detail','SELECT'),'logical-key diagnostics are admin only');
CREATE FUNCTION demo.unpinned(text,jsonb) RETURNS jsonb LANGUAGE sql STABLE AS $$SELECT '{}'::jsonb$$;
SELECT throws_ok($$SELECT redis_async.register_projector('unpinned','v1','demo.unpinned(text,jsonb)')$$,'P0001',NULL,'projectors require a pinned search_path');
SELECT is((redis_async._evaluate('{"sig":"demo.missing(text,jsonb)"}'))->>'error','projector_missing','missing projector has a distinct diagnostic');
SELECT redis_async.set_projector_guard('review','v1','canonical') \gset
SELECT is((SELECT digest_mode FROM redis_async.projector_version WHERE name='review' AND version='v1'),'canonical','definition checking is explicit');
SELECT is((SELECT coalesce(sum(applied+retired),0)::bigint FROM redis_async.terminal_partition_counts),(SELECT count(*) FROM redis_async.receipt_terminal),'terminal ledger matches actual partition contents');
SELECT ok(NOT (SELECT 'redis_async.resync_state'::regclass=ANY(extconfig) FROM pg_extension WHERE extname='pg_redis_async'),'runtime resync circuit is excluded from logical configuration dumps');
SELECT * FROM finish();
ROLLBACK;
