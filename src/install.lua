local current = redis.pcall('GET', KEYS[1])
if type(current) == 'table' and current.err then return redis.error_reply(current.err) end
if not current and ARGV[2] == 'auto_bootstrap_cache' then
  local ok = redis.pcall('SET', KEYS[1], ARGV[1], 'NX')
  if type(ok) == 'table' and ok.err then return redis.error_reply(ok.err) end
  if ok then return 2 end
  current = redis.call('GET', KEYS[1])
end
if type(current) ~= 'string' or redis.call('PTTL', KEYS[1]) ~= -1 then return -1 end
if ARGV[2] == 'strict_persistent' then
  if #current ~= 20 or not string.match(current, '^%d+$') or ARGV[1] <= current then return -1 end
else
  if not string.match(current, '^%d+:[%x%-]+:%d+$') or ARGV[1] <= current then return -1 end
end
redis.call('SET', KEYS[1], ARGV[1])
return 1
