local key, member, operation = KEYS[1], ARGV[1], ARGV[2]
local ttl, user, track = tonumber(ARGV[3]), ARGV[4], ARGV[5] == '1'
local now = now_millis()
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
if operation == 'remove' or operation == 'close' then
    local removed = redis.call('ZREM', key, member)
    if track and removed > 0 then
        local expiry = latest_lease(key)
        if expiry > now then
            if operation == 'close' then redis.call('HSET', active_at, user, now) end
            redis.call('ZADD', deadlines, expiry, user)
        else
            finish_activity(user, now, operation == 'close')
        end
    end
    return 1
end

if operation == 'refresh' and not redis.call('ZSCORE', key, member) then
    return 0
end
local first = track and operation == 'register' and redis.call('ZCARD', key) == 0
redis.call('ZADD', key, now + ttl, member)
redis.call('PEXPIRE', key, ttl)
if track then
    redis.call('HSET', active_at, user, now)
    redis.call('ZADD', deadlines, now + ttl, user)
    if first then publish_presence(user, now, true, cjson.null) end
end
return 1
