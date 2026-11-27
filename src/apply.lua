if redis.pcall('GET', KEYS[1]) ~= ARGV[1] or redis.call('PTTL', KEYS[1]) ~= -1 then return -1 end
local ops = cjson.decode(ARGV[2]); local time = redis.call('TIME'); local now = tonumber(time[1])*1000+math.floor(tonumber(time[2])/1000)
for _,op in ipairs(ops) do
  local cmd,key=op[1],KEYS[tonumber(op[2])]
  if cmd=='SET' or cmd=='JSON.SET' then
    if op[4]=='abs' and tonumber(op[5])<=now then redis.call('DEL',key)
    else
      if cmd=='SET' then redis.call('SET',key,op[3]) else redis.call('JSON.SET',key,'$',op[3]) end
      if op[4]=='abs' then redis.call('PEXPIREAT',key,op[5]) elseif op[4]=='rel' then redis.call('PEXPIRE',key,op[5]) elseif cmd=='JSON.SET' then redis.call('PERSIST',key) end
    end
  elseif cmd=='DEL' or cmd=='PERSIST' then redis.call(cmd,key)
  elseif cmd=='PEXPIREAT' then redis.call(cmd,key,op[3])
  else return redis.error_reply('invalid template') end
end
return 1
