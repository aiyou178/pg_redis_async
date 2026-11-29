SET LOCAL search_path=pg_catalog,redis_async,pg_temp;
REVOKE ALL ON ALL TABLES IN SCHEMA redis_async FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA redis_async FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA redis_async FROM PUBLIC;
-- No cluster role is created or modified. The GUC supports a deployment-owned name.
DO $$
DECLARE sender text:=coalesce(nullif(current_setting('pg_redis_async.sender_role',true),''),'redis_async_sender');f record;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=sender AND NOT rolcanlogin AND NOT rolsuper AND NOT rolbypassrls AND NOT rolcreaterole AND NOT rolcreatedb AND NOT rolreplication) THEN RAISE EXCEPTION 'provision a restricted NOLOGIN sender role first';END IF;
 EXECUTE format('GRANT USAGE ON SCHEMA redis_async TO %I,pg_monitor',sender);
 FOR f IN SELECT p.oid::regprocedure signature FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='redis_async' AND p.proname=ANY(ARRAY['_settings','_epoch','_connected','_net','_secret','_secret_update','_take','_take_batch','_evaluate','_grant_session','_seal','_db_seal','_result','_result_batch','_clean','_maintain_partitions','_has_work','_quota_init','_projector_digest','_metrics']) LOOP EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I',f.signature,sender);END LOOP;
END
$$;
GRANT EXECUTE ON FUNCTION redis_async.stats(text),redis_async.database_stats() TO pg_monitor;
