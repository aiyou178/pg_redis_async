BEGIN;
SELECT no_plan();
SELECT redis_async.request_worker_start() \gset
SELECT redis_async.set_enabled('a',true) \gset
SELECT redis_async.enqueue_batch('a','item',ARRAY(SELECT 't'||lpad(i::text,4,'0') FROM generate_series(1,270)i)) \gset
SELECT redis_async.mark_dirty_batch('a','item',ARRAY(SELECT 'd'||lpad(i::text,4,'0') FROM generate_series(1,270)i)) \gset
UPDATE redis_async.outbox_active SET state='retry',next_attempt_at=clock_timestamp()-interval '1 minute' WHERE logical_key='t0270';
UPDATE redis_async.outbox_active SET state='retry',next_attempt_at=clock_timestamp()+interval '1 hour' WHERE logical_key='t0269';
CREATE TEMP TABLE dispatches(batch integer,key text);
DO $$
DECLARE config jsonb;units jsonb;turn integer;
BEGIN
 SELECT jsonb_build_object('t',target,'g',generation,'epoch',epoch,'exclude',jsonb_build_array(jsonb_build_array('item','d0269')::text)) INTO config FROM redis_async.runtime WHERE target='a';
 FOR turn IN 1..8 LOOP
  units:=redis_async._take_batch(config,128,128);
  INSERT INTO dispatches SELECT turn,v->>'key' FROM jsonb_array_elements(units)v;
  PERFORM redis_async.mark_dirty_batch('a','item',ARRAY(SELECT v->>'key' FROM jsonb_array_elements(units)v WHERE v->>'key' LIKE 'd%'))
   WHERE EXISTS(SELECT FROM jsonb_array_elements(units)v WHERE v->>'key' LIKE 'd%');
  PERFORM redis_async.enqueue('a','item','new_'||turn);
  PERFORM redis_async._result_batch(config||jsonb_build_object('units',(
    SELECT coalesce(jsonb_agg(jsonb_build_object('work',v,'noop',true)),'[]') FROM jsonb_array_elements(units)v)));
 END LOOP;
END $$;
SELECT ok(EXISTS(SELECT FROM dispatches WHERE key='t0270' AND batch<=5),'due retry outside the first receipt page gets a bounded turn');
SELECT ok(EXISTS(SELECT FROM dispatches WHERE key='d0270' AND batch<=6),'dirty sentinel beyond 256 is served while earlier rows remain continuously hot');
SELECT ok(NOT EXISTS(SELECT FROM dispatches WHERE key IN ('t0269','d0269')),'future retry and excluded identity stay undispatched');
SELECT is((SELECT count(*) FROM redis_async.dirty_set),270::bigint,'superseded generations survive successful batches');
SELECT ok((SELECT bool_and(reason='noop') FROM redis_async.receipt_terminal WHERE target='a'),'bulk ACK preserves exact noop reasons');
SELECT ok((SELECT count(DISTINCT terminal_at) FROM redis_async.receipt_terminal WHERE target='a')<=8,'each successful batch samples one terminal timestamp');
SELECT is((SELECT sum(applied) FROM redis_async.terminal_partition_counts WHERE target='a'),(SELECT count(*)::numeric FROM redis_async.receipt_terminal WHERE target='a'),'batch proof ledger matches actual inserted rows');
SELECT * FROM finish();
ROLLBACK;
