BEGIN;
SELECT no_plan();
SELECT ok(NOT EXISTS(SELECT FROM pg_settings WHERE name='pg_redis_async.credentials_file'),'no registered credentials GUC');
SELECT ok(to_regprocedure('redis_async.configure_target(text,text,integer,integer,text,text,text,text)') IS NULL AND to_regprocedure('redis_async.rotate_target_security(text,text,text)') IS NULL,'legacy configuration interfaces removed');
SELECT ok(NOT EXISTS(SELECT FROM information_schema.columns WHERE table_schema='redis_async' AND column_name IN ('cred','ca','secret_digest','reload_generation')),'legacy storage is absent');
SELECT throws_ok(format('SELECT redis_async.add_destination(%L,%L)', 'invalid',j::text),'23514',NULL,description)
FROM (VALUES
 ('{}'::jsonb,'mandatory fields'), ('{"host":"x"}','missing security'),
 ('{"host":"x","security":null}','null security'), ('{"host":"x","security":{"auth":"none","password":"x"}}','none forbids passwords'),
 ('{"host":"x","security":{"auth":"password","username":"user","password":"x"}}','password-only forbids username'),
 ('{"host":"x","security":{"auth":"acl","username":"x"}}','ACL requires password'),
 ('{"host":"x","security":{"auth":"none","client_key":"a"}}','unpaired key rejected'),
 ('{"host":"x","security":{"auth":"none","ca_certificate":"bad"}}','invalid certificate rejected'),
 ('{"host":"x","security":{"auth":"none","ca_ref":"id"}}','file references rejected'),
 ('{"host":"x","security":{"auth":"none","username":null}}','explicit null rejected'),
 ('{"host":"x","port":"6379","security":{"auth":"none"}}','numeric strings rejected'),
 ('{"host":"x","db":0.5,"security":{"auth":"none"}}','fractional DB rejected'),
 ('{"host":"x","tls_mode":"disabled","tls_server_name":"x","security":{"auth":"none"}}','plain target forbids TLS name'),
 ('{"host":"x","options":{"batch_keys":3,"batch_rows":2},"security":{"auth":"none"}}','combined batch limits'),
 ('{"host":"x","options":{"max_inflight_batches":2},"security":{"auth":"none"}}','pool bounds constrain parallel batches'),
 ('{"host":"x","min_pool_size":2,"security":{"auth":"none"}}','min cannot exceed max'),
 ('{"host":"x","options":{"noop_verify_fence":"false"},"security":{"auth":"none"}}','boolean must have correct JSON type'),
 ('{"host":"x","credentials_ref":"x","security":{"auth":"none"}}','top-level legacy reference rejected')
) cases(j,description);
SELECT ok(NOT EXISTS(SELECT FROM redis_async.target WHERE name='invalid'),'invalid configuration has no side effects');
SELECT redis_async.add_destination('acl','{"host":"UPPER.INVALID","security":{"auth":"acl","username":"ONLY-PRIVATE-USER","password":"ONLY-PRIVATE-PASS"},"max_pool_size":3,"options":{"max_inflight_batches":3,"batch_rows":4,"batch_keys":4}}') \gset
SELECT ok((SELECT NOT enabled AND generation=sealed FROM redis_async.runtime WHERE target='acl'),'registration keeps a fresh target disabled and sealed');
SELECT ok((SELECT limits->>'credential_source'='database' AND (limits->>'security_configured')::bool FROM redis_async.stats('acl')),'stats expose provisioning state');
SELECT ok(redis_async._settings()::text NOT LIKE '%ONLY-PRIVATE-%' AND (SELECT to_jsonb(s)::text NOT LIKE '%ONLY-PRIVATE-%' FROM redis_async.stats('acl') s),'public worker settings and monitoring redact all credential values');
SELECT generation AS original FROM redis_async.runtime WHERE target='acl' \gset
SELECT is((redis_async.set_destination_security('acl','{"password":"ONLY-PRIVATE-PASS","username":"ONLY-PRIVATE-USER","auth":"acl"}')).generation,:original::bigint,'identical security is idempotent');
SAVEPOINT rotated;
SELECT redis_async.set_destination_security('acl','{"auth":"none"}') \gset
ROLLBACK TO rotated;
SELECT ok((SELECT auth_mode='acl' AND generation=:original FROM redis_async.target JOIN redis_async.runtime ON target=name WHERE name='acl'),'savepoint restores mode and generation');
SELECT is((redis_async.set_destination_security('acl','{"auth":"none"}')).generation,:original::bigint+1,'rotation changes exactly one generation');
SELECT ok((SELECT sealed=generation AND NOT enabled FROM redis_async.runtime WHERE target='acl'),'rotation preserves seal and disable');
SELECT ok((SELECT material::jsonb='{"auth":"none"}'::jsonb FROM redis_async.destination_security WHERE target='acl'),'explicit no-AUTH removes all password material');
SAVEPOINT retired;
SELECT redis_async.retire_target('acl','fixture') \gset
ROLLBACK TO retired;
SELECT ok(EXISTS(SELECT FROM redis_async.destination_security WHERE target='acl'),'retirement rollback preserves provisioning');
SELECT redis_async.retire_target('acl','fixture') \gset
SELECT ok(NOT EXISTS(SELECT FROM redis_async.destination_security WHERE target='acl'),'retirement removes private material');
SELECT throws_ok($$SELECT redis_async.set_destination_security('acl','{"auth":"none"}')$$,'P0001','unknown or retired target','retired target cannot be rotated');
SELECT ok(NOT has_table_privilege(role,'redis_async.destination_security','SELECT') AND NOT has_function_privilege(role,'redis_async.set_destination_security(text,jsonb)','EXECUTE'),role||' cannot read or rotate private material') FROM unnest(ARRAY['app','pg_monitor','redis_async_sender']) role;
SELECT ok(NOT EXISTS(SELECT FROM pg_extension,unnest(extconfig)c WHERE extname='pg_redis_async' AND c='redis_async.destination_security'::regclass),'dump excludes all private rows');
SELECT redis_async.set_enabled('a',true) \gset
SELECT redis_async.request_worker_start() \gset
SELECT redis_async._seal(jsonb_build_object('t',target,'g',generation,'epoch',epoch)) FROM redis_async.runtime WHERE target='b' \gset
SELECT ok(NOT redis_async._has_work(),'an enabled idle target does not compete for a sender solely because it is unsealed');
SELECT redis_async.enqueue('a','item','fair') \gset
SELECT ok(redis_async._has_work(),'a due receipt makes its database eligible for a sender');
-- Exercise the control path with a granted writer, as if a connection had been opened.
SELECT redis_async._epoch(jsonb_build_object('t',target,'g',generation)) FROM redis_async.runtime WHERE target='a' \gset
SELECT redis_async._grant_session(jsonb_build_object('t',target,'g',generation,'epoch',epoch)) FROM redis_async.runtime WHERE target='a' \gset
SELECT redis_async.request_worker_stop() \gset
SELECT ok(redis_async._has_work(),'an outstanding stop barrier remains eligible for service');
SELECT redis_async._seal(jsonb_build_object('t',target,'g',generation,'epoch',epoch)) FROM redis_async.runtime WHERE target='a' \gset
SELECT redis_async._db_seal(generation) FROM redis_async.database_control \gset
SELECT ok(NOT redis_async._has_work(),'a sealed stopped database with retained work yields its slot');
SELECT * FROM finish();
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
DO $$BEGIN
 BEGIN PERFORM redis_async.add_destination('serial','{"host":"x","security":{"auth":"none"}}'); RAISE EXCEPTION 'accepted fixed snapshot'; EXCEPTION WHEN SQLSTATE '25001' THEN NULL; END;
 BEGIN PERFORM redis_async.set_destination_security('a','{"auth":"none"}'); RAISE EXCEPTION 'accepted fixed snapshot'; EXCEPTION WHEN SQLSTATE '25001' THEN NULL; END;
END$$;
ROLLBACK;
