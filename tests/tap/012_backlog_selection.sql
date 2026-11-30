BEGIN;
SELECT plan(5);
SELECT redis_async.request_worker_start() \gset
SELECT redis_async.set_enabled('a',true) \gset
SELECT (redis_async.enqueue('a','item','older_receipt')).seq AS earlier_seq \gset
SELECT redis_async.mark_dirty('a','item','older_dirty');
UPDATE redis_async.outbox_active SET state='retry',next_attempt_at=now()+interval '1 hour';
UPDATE redis_async.dirty_set SET state='retry',next_attempt_at=now()+interval '1 hour';
ANALYZE redis_async.outbox_active;
ANALYZE redis_async.dirty_set;
SELECT redis_async.activate_projector('item','v1');
SELECT redis_async.mark_dirty('a','item','older_receipt');
SELECT (redis_async.enqueue('a','item','older_dirty')).seq AS later_seq \gset

-- Keep the statistics from a quiet queue. No sender runs in this fixture.
INSERT INTO redis_async.outbox_active(target,projector,version,revision,policy,logical_key,owner_role,cost)
SELECT 'a',p.name,p.version,p.revision,p.policy,'r'||n,current_user::regrole::oid,520
FROM redis_async.projector p CROSS JOIN generate_series(1,8192) n WHERE p.name='item';
INSERT INTO redis_async.dirty_set(target,projector,version,revision,policy,logical_key,cost)
SELECT 'a',p.name,p.version,p.revision,p.policy,'d'||n,520
FROM redis_async.projector p CROSS JOIN generate_series(1,8192) n WHERE p.name='item';
CREATE TEMP VIEW queue_reads AS
  SELECT sum(seq_tup_read+idx_tup_fetch)::bigint AS reads FROM pg_stat_xact_user_tables
  WHERE schemaname='redis_async' AND relname IN ('outbox_active','dirty_set');
SELECT reads AS previous_reads FROM queue_reads \gset
CREATE TEMP VIEW next_keys AS
  SELECT unit->>'key' AS key FROM redis_async.runtime r
  CROSS JOIN LATERAL jsonb_array_elements(redis_async._take_batch(
    jsonb_build_object('t',r.target,'g',r.generation),128,32)) unit WHERE r.target='a';
CREATE TEMP TABLE selected AS SELECT key FROM next_keys;
SELECT is((SELECT count(*) FROM selected),32::bigint,'a newly populated queue fills its dispatch batch');
SELECT ok(NOT EXISTS(SELECT FROM selected WHERE key IN ('older_dirty','older_receipt')),
          'either source can block a newer revision while an earlier retry is delayed');
SELECT cmp_ok((SELECT reads FROM queue_reads)-:previous_reads::bigint,'<',8192::bigint,
              'selecting 32 keys reads fewer tuples than one complete backlog source');
UPDATE redis_async.outbox_active SET state='dead' WHERE seq=:earlier_seq;
UPDATE redis_async.dirty_set SET state='dead' WHERE logical_key='older_dirty';
SELECT is((SELECT count(*) FROM next_keys WHERE key IN ('older_receipt','older_dirty')),2::bigint,
          'dead predecessors release the newer receipt and dirty row');
SELECT ok(current_setting('enable_sort')='on' AND current_setting('enable_seqscan')='on',
          'selection restores the caller''s planner settings');
SELECT * FROM finish();
ROLLBACK;
