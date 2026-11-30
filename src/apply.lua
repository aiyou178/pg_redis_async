local f = redis.pcall('GET', KEYS[1])
if type(f) == 'table' and f.err then return redis.error_reply(f.err) end
if f ~= ARGV[1] or redis.call('PTTL', KEYS[1]) ~= -1 then return -1 end
-- ARGV: fence token, operation count, conditional version key index/value,
-- then repeated command, key index, argument count, arguments.
local count = tonumber(ARGV[2])
local vk, version = tonumber(ARGV[3]), ARGV[4]
if vk then
  local old = redis.pcall('GET', KEYS[vk])
  if type(old) == 'table' and old.err then return redis.error_reply(old.err) end
  if old and (#old > 40 or not string.match(old, '^%d+$')) then return redis.error_reply('PGRA_VERSION_TYPE') end
  if old then
    old = string.gsub(old, '^0+', '')
    if old == '' then old = '0' end
  end
  if old and (#old > #version or (#old == #version and old > version)) then return 3 end
end
local allowed = {SET=true,DEL=true,UNLINK=true,PERSIST=true,PEXPIREAT=true,PEXPIRE=true,HSET=true,HDEL=true,SADD=true,SREM=true,ZADD=true,ZREM=true,['JSON.SET']=true,['JSON.DEL']=true}
local at = 5
for i = 1, count do
  local op, key, n = ARGV[at], KEYS[tonumber(ARGV[at+1])], tonumber(ARGV[at+2])
  if not allowed[op] or not key or not n or n < 0 or n > 512 then return redis.error_reply('PGRA_INVALID_PLAN') end
  local a = {key}
  for j=1,n do a[#a+1]=ARGV[at+2+j] end
  local result = redis.pcall(op, unpack(a))
  if type(result) == 'table' and result.err then return redis.error_reply(result.err) end
  at = at + 3 + n
end
if vk then redis.call('SET', KEYS[vk], version) end
return 1
