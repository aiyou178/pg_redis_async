-- The administrator provisions a persistent zero only on an isolated, fresh keyspace.
-- Fixed-width decimal strings preserve all 64 bits under Redis Lua 5.1.
local current = redis.pcall('GET', KEYS[1])
if type(current) ~= 'string' or #current ~= 20 or not string.match(current, '^%d+$') or redis.call('PTTL', KEYS[1]) ~= -1 then return -1 end
if current >= ARGV[1] then return -1 end
redis.call('SET', KEYS[1], ARGV[1]); return 1
