-- R22: capacity dimensions, scope policies, savepoints and proactive cleanup.
-- Requirements only; execute through the disposable PostgreSQL harness.
BEGIN;
SELECT no_plan();
SELECT redis_async.add_destination('admit','{"host":"admit.invalid","security":{"auth":"none"}}') \gset
SELECT redis_async.add_destination('admit_other','{"host":"admit-other.invalid","security":{"auth":"none"}}') \gset
SELECT redis_async.register_projector('admit','v1','demo.item_v1(text,jsonb)') \gset
SELECT redis_async.configure_projector_policy('admit',ARRAY[session_user]::regrole[],ARRAY['admit','admit_other'],ARRAY['demo:']) \gset
SELECT redis_async.activate_projector('admit','v1') \gset
SELECT redis_async.enqueue_batch('admit','admit',ARRAY['seed_1','seed_2','seed_3','seed_4']) AS seeds \gset
SELECT redis_async._finish_at('admit',ARRAY(SELECT x.seq FROM unnest(:'seeds'::redis_async.receipt[])x),'applied',NULL,statement_timestamp()-interval '2 minutes') \gset
SELECT redis_async.configure_limits('{"active_rows":16,"active_bytes":16384,"terminal_rows":8,"terminal_bytes":2048}','admit') \gset
SELECT redis_async.configure_limits('{"active_rows":100,"active_bytes":102400,"terminal_rows":100,"terminal_bytes":25600}') \gset
CREATE SEQUENCE demo.r22_trim_attempts;
CREATE FUNCTION demo.r22_count_trim() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
 IF OLD.target IN ('admit','admit_other') THEN PERFORM nextval('demo.r22_trim_attempts');END IF;
 RETURN OLD;
END
$$;
CREATE TRIGGER r22_count_trim BEFORE DELETE ON redis_async.receipt_terminal FOR EACH ROW EXECUTE FUNCTION demo.r22_count_trim();
SELECT ok(NOT has_function_privilege('app','redis_async._quota_try_reserve(text,bigint,bigint,bigint)','EXECUTE'),'dimension masks are an internal entry point');
SELECT ok(NOT has_function_privilege('app','redis_async._reserve_pair(text,bigint,bigint,bigint)','EXECUTE'),'paired reservations are an internal entry point');
SELECT is((SELECT proconfig FROM pg_proc WHERE oid='redis_async._init_budget(text,bigint)'::regprocedure),ARRAY['search_path=pg_catalog'],'fresh compatibility helper has a pinned search path');

SAVEPOINT dimensions;
SELECT lives_ok($$SELECT redis_async.configure_limits('{"active_rows":1,"active_bytes":1,"terminal_rows":4,"terminal_bytes":1024}','admit')$$,'lowering bounds accounts for this transaction''s released active reservations');
SELECT redis_async._quota_usage('admit') AS before_target \gset
SELECT redis_async._quota_usage('') AS before_db \gset
SELECT is(redis_async._quota_try_reserve('admit',2,2,1),7,'failed masks include rows, bytes and terminal slots');
SELECT is(redis_async._quota_usage('admit'),:'before_target'::jsonb,'failed dimensions retain no partial reservation');
SELECT is(redis_async._reserve_pair('admit',2,2,1),ARRAY[0,7],'paired attempt reports both scopes');
SELECT is(redis_async._quota_usage(''),:'before_db'::jsonb,'a target failure immediately releases the successful DB reservation');
SELECT is(redis_async._quota_try_reserve('admit',1,0,0),0,'zero terminal increment needs no terminal capacity');
SELECT redis_async._quota_unreserve('admit',1,0,0) \gset
SELECT is(redis_async._quota_usage('admit'),:'before_target'::jsonb,'successful mask reservation can be explicitly undone');
ROLLBACK TO dimensions;

SAVEPOINT active_rows;
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','0 seconds') \gset
SELECT redis_async.set_overflow_policy(NULL,'fail_open_resync','0 seconds') \gset
SELECT redis_async.enqueue('admit','admit','held') \gset
SELECT redis_async.configure_limits('{"active_rows":1}','admit') \gset
SELECT redis_async._quota_usage('admit') AS before_target \gset
SELECT redis_async._quota_usage('') AS before_db \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','row_overflow')$$,'53000','queue capacity exhausted','passing database fail-open cannot override failing target eviction');
SELECT ok(NOT (SELECT is_called FROM demo.r22_trim_attempts),'active-row failure never attempts proof deletion');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit'),4::bigint,'active-row overflow retains all proofs');
SELECT is(redis_async._quota_usage('admit'),:'before_target'::jsonb,'active-row failure preserves target state and cleanup counters');
SELECT is(redis_async._quota_usage(''),:'before_db'::jsonb,'active-row failure leaks no DB reservation');
ROLLBACK TO active_rows;

SAVEPOINT active_bytes;
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','0 seconds') \gset
SELECT redis_async.set_overflow_policy(NULL,'fail_open_resync','0 seconds') \gset
SELECT redis_async.enqueue('admit','admit','held') \gset
SELECT redis_async.configure_limits('{"active_bytes":1024}','admit') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','byte_overflow')$$,'53000','queue capacity exhausted','byte-only exhaustion is governed by the failed target');
SELECT ok(NOT (SELECT is_called FROM demo.r22_trim_attempts),'active-byte failure never attempts proof deletion');
SELECT is((SELECT count(*) FROM redis_async.terminal_partition_deletes WHERE target='admit'),0::bigint,'active-only rejection creates no deletion ledger entry');
ROLLBACK TO active_bytes;

SAVEPOINT mixed_active;
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','0 seconds') \gset
SELECT redis_async.set_overflow_policy(NULL,'fail_open_resync','0 seconds') \gset
SELECT redis_async.enqueue('admit_other','admit','held_elsewhere') \gset
SELECT redis_async.configure_limits('{"active_rows":1}') \gset
SELECT redis_async._quota_usage('admit') AS before_target \gset
SELECT redis_async._quota_usage('') AS before_db \gset
SELECT ok(redis_async.enqueue('admit','admit','omitted') IS NULL,'DB active overflow may fail-open when target capacity passes');
SELECT ok(NOT (SELECT is_called FROM demo.r22_trim_attempts),'a passing eviction scope does not authorize deleting proofs');
SELECT is(redis_async._quota_usage('admit'),:'before_target'::jsonb,'fail-open preserves target counters and proof history');
SELECT is(redis_async._quota_usage(''),:'before_db'::jsonb,'fail-open releases a successful target reservation');
SELECT ok(EXISTS(SELECT FROM redis_async.resync_state WHERE target='admit'),'omission persists a resync request');
ROLLBACK TO mixed_active;

SAVEPOINT precedence;
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}','admit') \gset
SELECT redis_async.set_overflow_policy('admit','backpressure','0 seconds') \gset
SELECT redis_async.set_overflow_policy(NULL,'fail_open_resync','0 seconds') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','target_strict')$$,'53000','queue capacity exhausted','explicit target backpressure wins over passing DB fail-open');
SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','target_strict_evict')$$,'53000','queue capacity exhausted','explicit target backpressure wins over passing DB eviction');
SELECT ok(NOT (SELECT is_called FROM demo.r22_trim_attempts),'target-only strict failures never trim proofs');
SELECT redis_async.set_overflow_policy('admit','fail_open_resync','0 seconds') \gset
SELECT redis_async.set_overflow_policy(NULL,'backpressure','0 seconds') \gset
SELECT ok(redis_async.enqueue('admit','admit','target_open') IS NULL,'passing DB backpressure cannot override target-only fail-open');
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','both_full')$$,'53000','queue capacity exhausted','simultaneous failures require every failed scope to allow omission');
ROLLBACK TO precedence;

SAVEPOINT inherited;
SELECT redis_async.set_overflow_policy(NULL,'fail_open_resync','10 seconds') \gset
SELECT is((SELECT overflow FROM redis_async._limits('admit_other')),'fail_open_resync','an absent target policy inherits DB overflow');
SELECT is((SELECT minimum_retention FROM redis_async._limits('admit_other')),interval '10 seconds','an absent target policy inherits DB minimum retention');
SELECT redis_async.configure_limits('{"active_rows":2}','admit_other') \gset
SELECT redis_async.set_overflow_policy(NULL,'backpressure','2 hours') \gset
SELECT is((SELECT overflow FROM redis_async._limits('admit_other')),'fail_open_resync','an explicit policy row retains its copied overflow after DB changes');
SELECT is((SELECT minimum_retention FROM redis_async._limits('admit_other')),interval '10 seconds','an explicit row retains the copied floor after DB changes');
SELECT is((SELECT overflow FROM redis_async._limits('')),'backpressure','database fallback remains independently configurable');
ROLLBACK TO inherited;

SAVEPOINT both_terminal;
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}','admit') \gset
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}') \gset
SELECT is(redis_async._reserve_pair('admit',1,512,1),ARRAY[4,4],'DB and target terminal exhaustion are both reported');
SELECT redis_async.set_overflow_policy(NULL,'backpressure','0 seconds') \gset
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','0 seconds') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','db_strict_target_evict')$$,'53000','queue capacity exhausted','target eviction cannot bypass simultaneous DB backpressure');
SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds') \gset
SELECT redis_async.set_overflow_policy('admit','backpressure','0 seconds') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','db_evict_target_strict')$$,'53000','queue capacity exhausted','DB eviction cannot bypass simultaneous target backpressure');
SELECT redis_async.set_overflow_policy('admit','fail_open_resync','0 seconds') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','db_evict_target_open')$$,'53000','queue capacity exhausted','DB eviction cannot replace simultaneous target omission with proof deletion');
SELECT redis_async.set_overflow_policy(NULL,'fail_open_resync','0 seconds') \gset
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','0 seconds') \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','db_open_target_evict')$$,'53000','queue capacity exhausted','target eviction cannot replace simultaneous DB omission with proof deletion');
SELECT ok(NOT (SELECT is_called FROM demo.r22_trim_attempts),'mixed simultaneous failures never attempt proof deletion');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit'),4::bigint,'mixed simultaneous failures preserve all successful proofs');
SELECT ok(NOT EXISTS(SELECT FROM redis_async.resync_state WHERE target='admit'),'mixed strict failures do not record a false resync omission');
SELECT redis_async.set_overflow_policy('admit','fail_open_resync','0 seconds') \gset
SELECT ok(redis_async.enqueue('admit','admit','both_open') IS NULL,'both failing scopes can explicitly agree to omit work');
SELECT ok(NOT (SELECT is_called FROM demo.r22_trim_attempts),'unanimous fail-open also leaves all proofs untouched');
ROLLBACK TO both_terminal;

SAVEPOINT both_evict;
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}','admit') \gset
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}') \gset
SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds') \gset
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','0 seconds') \gset
SELECT ok(redis_async.enqueue('admit','admit','both_evict') IS NOT NULL,'both terminal failures can explicitly authorize local eviction');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit'),0::bigint,'unanimous eviction frees both scopes in one local trim');
ROLLBACK TO both_evict;

SAVEPOINT target_evict;
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}','admit') \gset
SELECT redis_async.set_overflow_policy(NULL,'backpressure','0 seconds') \gset
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','0 seconds') \gset
SELECT ok(redis_async.enqueue('admit','admit','target_evict') IS NOT NULL,'passing DB backpressure does not veto target-only eviction');
ROLLBACK TO target_evict;

SAVEPOINT no_global_fallback;
SELECT redis_async.enqueue('admit_other','admit','eligible_other') AS eligible_other \gset
SELECT redis_async._finish_at('admit_other',ARRAY[(:'eligible_other'::redis_async.receipt).seq],'applied',NULL,statement_timestamp()-interval '2 minutes') \gset
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}','admit') \gset
SELECT redis_async.configure_limits('{"terminal_rows":5,"terminal_bytes":1280}') \gset
SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds') \gset
SELECT redis_async.set_overflow_policy('admit','evict_oldest_applied','1 hour') \gset
SELECT redis_async.set_overflow_policy('admit_other','backpressure','0 seconds') \gset
SELECT is(redis_async._reserve_pair('admit',1,512,1),ARRAY[4,4],'both scopes remain full when target proofs are floor-protected');
SELECT last_value AS trim_calls FROM demo.r22_trim_attempts \gset
SELECT redis_async._quota_usage('') AS before_db \gset
SELECT throws_ok($$SELECT redis_async.enqueue('admit','admit','no_futile_fallback')$$,'53000','queue capacity exhausted','a target with no eligible local proofs cannot use global fallback');
-- Sequence increments survive subtransaction abort: row counts alone would
-- miss pointless cross-target deletes that were subsequently rolled back.
SELECT is((SELECT last_value FROM demo.r22_trim_attempts),:trim_calls::bigint,'unresolved target pressure attempts no cross-target deletion');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit_other'),1::bigint,'the other target retains its eligible proof');
SELECT is(redis_async._quota_usage(''),:'before_db'::jsonb,'failed local eviction preserves all DB credits and counters');
ROLLBACK TO no_global_fallback;

SAVEPOINT inherited_recent_floor;
SELECT ok(NOT EXISTS(SELECT FROM redis_async.quota_policy WHERE scope='admit_other'),'recent-floor fixture has no explicit target policy');
SELECT redis_async.enqueue('admit_other','admit','recent') AS recent \gset
SELECT redis_async._finish_at('admit_other',ARRAY[(:'recent'::redis_async.receipt).seq],'applied',NULL,statement_timestamp()-interval '5 seconds') \gset
SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds') \gset
SELECT redis_async.configure_limits('{"terminal_rows":5,"terminal_bytes":1280}') \gset
SELECT is((SELECT minimum_retention FROM redis_async._limits('admit_other')),interval '0 seconds','a zero DB floor has no hidden one-minute target minimum');
SELECT ok(redis_async.enqueue('admit_other','admit','after_recent') IS NOT NULL,'DB-only terminal pressure can reclaim a recent proof using the inherited floor');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit_other'),0::bigint,'the recent target proof was actually evicted');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit'),4::bigint,'local recent-proof trim avoids unrelated target history');
ROLLBACK TO inherited_recent_floor;

SAVEPOINT global_eviction;
SELECT redis_async.set_overflow_policy('admit','backpressure','0 seconds') \gset
SELECT redis_async.set_overflow_policy('admit_other','backpressure','0 seconds') \gset
SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds') \gset
SELECT redis_async.configure_limits('{"terminal_rows":4,"terminal_bytes":1024}') \gset
SELECT ok(redis_async.enqueue('admit_other','admit','cross_target') IS NOT NULL,'actual DB terminal pressure authorizes cross-target fallback');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit'),0::bigint,'DB eviction reclaims eligible history from another target');
SELECT is((redis_async._quota_usage('admit_other')->>'active_rows')::bigint,1::bigint,'successful retry retains exactly one active-row reservation');
SELECT is((SELECT pending FROM redis_async.stats('admit_other')),1::bigint,'public stats expose the successfully admitted pending work');
SELECT is((SELECT (limits->'quota'->>'active_rows')::bigint FROM redis_async.stats('admit_other')),1::bigint,'public nested quota reports actual active usage');
ROLLBACK TO global_eviction;

SAVEPOINT limit_savepoints;
SELECT redis_async.configure_limits('{"active_rows":100}','admit') \gset
SELECT redis_async.configure_limits('{"active_rows":500}','admit') \gset
SAVEPOINT discarded_limit;
SELECT redis_async.configure_limits('{"active_rows":450}','admit') \gset
ROLLBACK TO discarded_limit;
SELECT redis_async.configure_limits('{"active_rows":150}','admit') \gset
SELECT is((SELECT active_rows FROM redis_async._limits('admit')),150::bigint,'the final surviving SQL limit ignores an aborted savepoint');
SELECT is(redis_async._quota_try_reserve('admit',151,0,0),1,'same-transaction admission uses the final surviving bound');
ROLLBACK TO limit_savepoints;

SAVEPOINT retired_cleanup;
SELECT redis_async.enqueue('admit_other','admit','protected') AS protected \gset
SELECT redis_async._finish_at('admit_other',ARRAY[(:'protected'::redis_async.receipt).seq],'applied',NULL,statement_timestamp()-interval '2 minutes') \gset
SELECT redis_async.set_overflow_policy('admit_other','backpressure','1 hour') \gset
SELECT redis_async.set_overflow_policy('admit','backpressure','0 seconds') \gset
SELECT redis_async.retire_target('admit','r22_fixture') \gset
SELECT redis_async.set_overflow_policy(NULL,'evict_oldest_applied','0 seconds') \gset
SELECT redis_async.configure_limits('{"terminal_rows":5,"terminal_bytes":1280}') \gset
SELECT redis_async._clean() \gset
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit'),0::bigint,'DB high-watermark cleanup includes retired targets');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit_other'),1::bigint,'DB high-watermark cleanup honors the other target retention floor');
SELECT is((redis_async._quota_usage('')->>'reserved_terminal_rows')::bigint,1::bigint,'proactive cleanup releases DB terminal capacity');
SELECT is((redis_async._quota_usage('admit')->>'total_clean_deleted')::bigint,4::bigint,'retired scope cleanup is accounted once');
SELECT is((SELECT coalesce(sum(applied+retired),0)::bigint FROM redis_async.terminal_partition_counts),(SELECT count(*) FROM redis_async.receipt_terminal),'proactive cleanup keeps net ledgers equal to history');
ROLLBACK TO retired_cleanup;
-- Keep the last assertion outside the rolled-back savepoint, as in the
-- transaction suite: pgTAP's current-test bookkeeping is transactional too.
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='admit'),4::bigint,'savepoint rollback restores proofs removed by proactive cleanup');
SELECT * FROM finish();
ROLLBACK;
