CREATE SCHEMA demo;
CREATE TABLE demo.item(k text PRIMARY KEY,v text NOT NULL);
GRANT USAGE ON SCHEMA demo TO redis_async_sender;
GRANT SELECT ON demo.item TO redis_async_sender;
CREATE FUNCTION demo.item_v1(k text,ctx jsonb) RETURNS jsonb LANGUAGE plpgsql STABLE SET search_path=pg_catalog AS $$
DECLARE v text; key text:='demo:'||k;BEGIN
 SELECT i.v INTO v FROM demo.item i WHERE i.k=$1;
 IF k='invalid' AND v IS NULL THEN RETURN jsonb_build_object('operations',jsonb_build_array(jsonb_build_object('kind','unknown')));END IF;
 IF k='noop' THEN RETURN '{"operations":[],"noop":true}';END IF;
 IF k='slow' THEN PERFORM pg_sleep(1); END IF;
 IF k='script' THEN RETURN jsonb_build_object('operations',jsonb_build_array(jsonb_build_object('kind','script','name','replace','version','v1','keys',ARRAY[key],'args',ARRAY[v])));END IF;
 IF k='forbidden' THEN key:='__pg_redis_async:bad'; END IF;
 IF k='json' THEN RETURN jsonb_build_object('operations',jsonb_build_array(jsonb_build_object('kind','json_set','key',key,'value',jsonb_build_object('v',v),'expiry',jsonb_build_object('kind','relative','ms',10000))));END IF;
 IF v IS NULL THEN RETURN jsonb_build_object('operations',jsonb_build_array(jsonb_build_object('kind','delete','keys',ARRAY[key])));END IF;
 RETURN jsonb_build_object('operations',jsonb_build_array(jsonb_build_object('kind','set','key',key,'value',v,'expiry',CASE WHEN k='expired' THEN '{"kind":"absolute","unix_ms":1}'::jsonb ELSE '{"kind":"none"}'::jsonb END)));END $$;
SELECT redis_async.register_script('replace','v1',$s$redis.call('SET', KEYS[1], ARGV[1])$s$,ARRAY['demo:']);
SELECT redis_async.register_projector('item','v1','demo.item_v1(text,jsonb)', '{}',ARRAY['replace@v1']);
SELECT redis_async.configure_projector_policy('item',ARRAY['app','postgres']::regrole[],ARRAY['a','b'],ARRAY['demo:']);
SELECT redis_async.activate_projector('item','v1');
GRANT USAGE ON SCHEMA redis_async TO app,stranger;
GRANT EXECUTE ON FUNCTION redis_async.receipt_status(redis_async.receipt[]),redis_async.wait_synced(redis_async.receipt[],int) TO app,stranger;
GRANT EXECUTE ON FUNCTION redis_async.enqueue(text,text,text),redis_async.enqueue_batch(text,text,text[]),redis_async.transaction_receipts(text[]) TO app;

CREATE FUNCTION demo.backdate_receipts(age interval,ids bigint[]) RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE d date:=((statement_timestamp()-age) AT TIME ZONE 'UTC')::date;n text:='receipt_'||to_char(d,'YYYYMMDD');
BEGIN
 PERFORM pg_advisory_xact_lock(1970651255,0);
 IF to_regclass('redis_async.'||n) IS NULL THEN
  EXECUTE format('CREATE TABLE redis_async.%I PARTITION OF redis_async.receipt_terminal FOR VALUES FROM (%L) TO (%L)',n,d::text||' 00:00:00+00',(d+1)::text||' 00:00:00+00');
  EXECUTE format('ALTER EXTENSION pg_redis_async ADD TABLE redis_async.%I',n);
 END IF;
 UPDATE redis_async.receipt_terminal SET terminal_at=statement_timestamp()-age WHERE seq=ANY(ids);
END
$$;
