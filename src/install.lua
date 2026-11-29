local current = redis.pcall('GET', KEYS[1])
if type(current) == 'table' and current.err then return redis.error_reply(current.err) end
local witness = false
if ARGV[2] == 'auto_bootstrap_cache' then
  witness = redis.pcall('GET', KEYS[2])
  if type(witness) == 'table' and witness.err then return redis.error_reply(witness.err) end
  if witness and (#witness > 100 or not string.match(witness, '^%d+:[%x%-]+:%d+$')) then return redis.error_reply('PGRA_FENCE_MODE') end
end
if not current and ARGV[2] == 'auto_bootstrap_cache' then
  -- A witness survives a lost bootstrap reply. PostgreSQL deduplicates it
  -- against the last observed cold token; acknowledging resync keeps that token.
  redis.call('SET', KEYS[2], ARGV[1])
  local ok = redis.pcall('SET', KEYS[1], ARGV[1], 'NX')
  if type(ok) == 'table' and ok.err then return redis.error_reply(ok.err) end
  if ok then return {2, ARGV[1]} end
  current = redis.call('GET', KEYS[1])
end
if type(current) ~= 'string' or redis.call('PTTL', KEYS[1]) ~= -1 then return {-1, false} end
if ARGV[2] == 'strict_persistent' then
  if #current ~= 20 or not string.match(current, '^%d+$') then return redis.error_reply('PGRA_FENCE_MODE') end
  if ARGV[1] <= current then return {-1, false} end
else
  -- The SQL control plane requires a confirmed pause before mode changes.
  -- Cache mode may supersede a sealed legacy decimal token. Going back to
  -- strict mode still requires isolation and an explicit persistent reseed.
  if #current == 20 and string.match(current, '^%d+$') then
    -- Explicit strict -> cache transition, not a cache-cold bootstrap.
  elseif not string.match(current, '^%d+:[%x%-]+:%d+$') then
    return redis.error_reply('PGRA_FENCE_MODE')
  elseif ARGV[1] <= current then
    return {-1, false}
  end
end
redis.call('SET', KEYS[1], ARGV[1])
return {1, witness}
