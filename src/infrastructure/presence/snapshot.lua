local now = now_millis()
local watcher, watcher_ttl = ARGV[1], tonumber(ARGV[2])
local items = {}
for i = 3, #ARGV do
    local id = ARGV[i]
    if watcher ~= '' then
        local key = user_key(id, 'presence-watchers')
        redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
        redis.call('ZADD', key, now + watcher_ttl, watcher)
        redis.call('PEXPIREAT', key, latest_lease(key))
    end
    local remaining = math.max(0, latest_lease(user_key(id, 'routes')) - now)
    local last_seen = 0
    if remaining == 0 then
        last_seen = math.max(
            tonumber(redis.call('ZSCORE', pending, id)) or 0,
            tonumber(redis.call('HGET', active_at, id)) or 0
        )
    end
    items[i - 2] = {remaining, last_seen}
end
return {tonumber(redis.call('GET', sequence)) or 0, items}
