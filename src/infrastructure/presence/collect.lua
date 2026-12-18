local now = now_millis()
local batch = tonumber(ARGV[2])
for _, user in ipairs(redis.call('ZRANGEBYSCORE', deadlines, '-inf', now, 'LIMIT', 0, batch)) do
    local expiry = latest_lease(user_key(user, 'routes'))
    if expiry > now then
        redis.call('ZADD', deadlines, expiry, user)
    else
        finish_activity(user, now, false)
    end
end

if redis.call('ZCARD', pending) == 0 or not redis.call('SET', claim, ARGV[1], 'NX', 'PX', ARGV[3]) then
    return {}
end
return redis.call('ZRANGE', pending, 0, batch - 1, 'WITHSCORES')
