SET LOCAL search_path = pg_catalog, redis_async, pg_temp;

REVOKE ALL ON ALL TABLES IN SCHEMA redis_async FROM PUBLIC;

REVOKE ALL ON ALL SEQUENCES IN SCHEMA redis_async FROM PUBLIC;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA redis_async FROM PUBLIC;

-- Provision this NOLOGIN role once per cluster; no cluster roles created or modified by installation.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT
    FROM
      pg_roles
    WHERE
      rolname = 'redis_async_sender'
      AND NOT rolcanlogin
      AND NOT rolsuper
      AND NOT rolbypassrls
      AND NOT rolcreaterole) THEN
  RAISE EXCEPTION 'create restricted NOLOGIN role redis_async_sender before installing';
END IF;
END
$$;

GRANT USAGE ON SCHEMA redis_async TO redis_async_sender, pg_monitor;

GRANT EXECUTE ON FUNCTION redis_async._settings (), redis_async._epoch (jsonb), redis_async._net (jsonb), redis_async._secret (jsonb), redis_async._take (jsonb), redis_async._evaluate (jsonb), redis_async._grant_session (jsonb), redis_async._seal (jsonb), redis_async._db_seal (bigint), redis_async._result (jsonb), redis_async._clean () TO redis_async_sender;

GRANT EXECUTE ON FUNCTION redis_async.stats (text), redis_async.database_stats () TO pg_monitor;
