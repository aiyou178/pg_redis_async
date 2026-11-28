BEGIN;
SELECT plan(34);
SELECT redis_async.configure_target('pool_test','pool.invalid') \gset
SELECT is((SELECT min_pool_size FROM redis_async.target WHERE name='pool_test'),1,'minimum idle pool defaults to one');
SELECT is((SELECT max_pool_size FROM redis_async.target WHERE name='pool_test'),1,'maximum physical pool defaults to one');
SELECT redis_async.set_target_pool('pool_test',2,3) \gset
SELECT is((SELECT min_pool_size FROM redis_async.target WHERE name='pool_test'),2,'minimum pool is configurable');
SELECT is((SELECT max_pool_size FROM redis_async.target WHERE name='pool_test'),3,'maximum pool is configurable');
SELECT generation AS pool_generation FROM redis_async.runtime WHERE target='pool_test' \gset
SELECT redis_async.set_target_pool('pool_test',2,3) \gset
SELECT is((SELECT generation FROM redis_async.runtime WHERE target='pool_test'),:pool_generation::bigint,'identical pool settings do not rotate generation');
SAVEPOINT pool_change;
SELECT redis_async.set_target_pool('pool_test',0,1) \gset
ROLLBACK TO pool_change;
SELECT is((SELECT min_pool_size FROM redis_async.target WHERE name='pool_test'),2,'savepoint rollback restores pool bounds');
SELECT throws_ok($$SELECT redis_async.set_target_pool('pool_test',3,2)$$,'P0001',NULL,'minimum cannot exceed maximum');
SELECT throws_ok($$SELECT redis_async.set_target_pool('pool_test',-1,1)$$,'P0001',NULL,'negative minimum rejected');
SELECT throws_ok($$SELECT redis_async.set_target_pool('pool_test',0,0)$$,'P0001',NULL,'zero maximum rejected');
SELECT throws_ok($$SELECT redis_async.set_target_pool('pool_test',0,33)$$,'P0001',NULL,'hard socket ceiling enforced');
SELECT throws_ok($$SELECT redis_async.set_target_pool('pool_test',NULL,1)$$,'P0001',NULL,'null pool setting rejected');
SELECT throws_ok($$SELECT redis_async.set_target_pool('missing',0,1)$$,'P0001','unknown or retired target','unknown target rejected');
SELECT is((SELECT limits#>>'{pool,max_pool_size}' FROM redis_async.stats('pool_test')),'3','monitor stats expose pool bounds');
SELECT is((redis_async.database_stats()#>>'{retention,applied}')::interval,interval '24 hours','default applied retention');
SELECT is((redis_async.database_stats()#>>'{retention,retired}')::interval,interval '7 days','default retirement retention');
SELECT redis_async.set_retention('2 days','10 days') \gset
SELECT is((SELECT applied FROM redis_async.retention_policy),interval '48 hours','configured applied duration is normalized');
SAVEPOINT retention_change;
SELECT redis_async.set_retention('1 hour','2 hours') \gset
ROLLBACK TO retention_change;
SELECT is((SELECT applied FROM redis_async.retention_policy),interval '48 hours','savepoint rollback restores retention');
SELECT throws_ok($$SELECT redis_async.set_retention('0','1 day')$$,'P0001',NULL,'zero retention rejected');
SELECT throws_ok($$SELECT redis_async.set_retention('1 day','-1 second')$$,'P0001',NULL,'negative retention rejected');
SELECT throws_ok($$SELECT redis_async.set_retention(NULL,'1 day')$$,'P0001',NULL,'null retention rejected');
SELECT throws_ok($$SELECT redis_async.set_retention('1 month','1 day')$$,'P0001',NULL,'calendar months rejected for fixed duration');
SELECT ok((SELECT 'redis_async.retention_policy'::regclass=ANY(extconfig) FROM pg_extension WHERE extname='pg_redis_async'),'explicit retention configuration is included in logical dumps');
SET SESSION AUTHORIZATION app;
SELECT throws_ok($$SELECT redis_async.set_target_pool('pool_test',0,1)$$,'42501',NULL,'application cannot resize pools');
SELECT throws_ok($$SELECT redis_async.set_retention('1 hour','1 day')$$,'42501',NULL,'application cannot change retention');
RESET SESSION AUTHORIZATION;
-- Only the privileged fixture synthesizes acknowledgements; no network is needed
-- to test terminal cleanup, reservations and the exact lookup after expiration.
SELECT (redis_async.enqueue('a','item','retention_applied')).seq AS applied_seq \gset
SELECT redis_async._finish('a',ARRAY[:applied_seq]::bigint[],'applied',NULL) \gset
SELECT (redis_async.enqueue('a','item','retention_retired')).seq AS retired_seq \gset
SELECT redis_async._finish('a',ARRAY[:retired_seq]::bigint[],'retired','fixture') \gset
SELECT (redis_async.enqueue('a','item','retention_pending')).seq AS pending_seq \gset
UPDATE redis_async.receipt_terminal SET terminal_at=statement_timestamp()-interval '3 hours' WHERE seq IN (:applied_seq,:retired_seq);
SELECT is(redis_async._clean(),0,'longer configured windows keep both terminal states');
SELECT redis_async.set_retention('1 hour','4 hours') \gset
SELECT is(redis_async._clean(),1,'shorter applied window affects existing terminal timestamps only');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:applied_seq)::redis_async.receipt])),'unknown','expired exact receipt becomes unknown');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:retired_seq)::redis_async.receipt])),'retired','retired uses its separate window');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:pending_seq)::redis_async.receipt])),'pending','pending is never expired by retention');
SELECT is((SELECT sum(reserved-active-applied-retired)::bigint FROM redis_async.budget),0::bigint,'cleanup preserves quota accounting');
SELECT (redis_async.enqueue('a','item','retention_retry')).seq AS retry_seq \gset
SELECT (redis_async.enqueue('a','item','retention_dead')).seq AS dead_seq \gset
SELECT redis_async._result(jsonb_build_object('t','a','g',generation,'epoch',epoch,'ids',jsonb_build_array(:retry_seq),'err','fixture')) FROM redis_async.runtime WHERE target='a' \gset
SELECT format($f$DO $body$ BEGIN FOR i IN 1..10 LOOP PERFORM redis_async._result(jsonb_build_object('t','a','g',generation,'epoch',epoch,'ids',jsonb_build_array(%s),'err','fixture')) FROM redis_async.runtime WHERE target='a'; END LOOP; END $body$$f$,:dead_seq) \gexec
UPDATE redis_async.outbox_active SET created_at=statement_timestamp()-interval '100 days' WHERE seq IN (:retry_seq,:dead_seq);
SELECT redis_async._clean() \gset
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:retry_seq)::redis_async.receipt])),'pending','old retry work never expires');
SELECT is((SELECT status FROM redis_async.receipt_status(ARRAY[('a',:dead_seq)::redis_async.receipt])),'dead','old dead work never expires');
SELECT redis_async.enqueue_batch('a','item',ARRAY(SELECT 'bounded_'||n FROM generate_series(1,105) n)) \gset
SELECT redis_async._finish('a',array_agg(seq),'applied',NULL) FROM redis_async.outbox_active WHERE logical_key LIKE 'bounded_%' \gset
UPDATE redis_async.receipt_terminal SET terminal_at=statement_timestamp()-interval '2 hours' WHERE target='a' AND state='applied';
SELECT is(redis_async._clean(),100,'one cleanup bounds the applied deletions to 100');
SELECT is((SELECT count(*) FROM redis_async.receipt_terminal WHERE target='a' AND state='applied'),5::bigint,'bounded cleanup retains remaining expired rows for another sweep');
SELECT * FROM finish();
ROLLBACK;
