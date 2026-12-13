local prefix = 'andruha:ws:v1'
local presence = prefix .. ':presence:'
local deadlines = presence .. 'deadlines'
local active_at = presence .. 'active-at'
local pending = presence .. 'pending'
local sequence = presence .. 'sequence'
local claim = presence .. 'claim'

local function now_millis()
    local time = redis.call('TIME')
    return tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end

local function user_key(user, suffix)
    return prefix .. ':user:{' .. user .. '}:' .. suffix
end

local function latest_lease(key)
    return tonumber(redis.call('ZREVRANGE', key, 0, 0, 'WITHSCORES')[2]) or 0
end

local function publish_presence(user, now, online, last_seen_at)
    local watchers = user_key(user, 'presence-watchers')
    redis.call('ZREMRANGEBYSCORE', watchers, '-inf', now)
    local interested = redis.call('ZRANGE', watchers, 0, -1)
    if #interested == 0 then return end

    local notice = cjson.encode({
        userId = user, online = online, lastSeenAt = last_seen_at,
        revision = redis.call('INCR', sequence)
    })
    local nodes = {}
    for _, watcher in ipairs(interested) do
        local node = string.match(watcher, '^([%x%-]+):[%x%-]+$')
        if node and not nodes[node] then
            nodes[node] = true
            redis.call('PUBLISH', prefix .. ':gateway:' .. node, notice)
        end
    end
end

local function finish_activity(user, now, confirmed_close)
    redis.call('ZREM', deadlines, user)
    local observed = tonumber(redis.call('HGET', active_at, user))
    if not observed then return end

    redis.call('HDEL', active_at, user)
    local last_seen_at = confirmed_close and math.max(now, observed) or observed
    redis.call('ZADD', pending, 'GT', last_seen_at, user)
    publish_presence(user, now, false, last_seen_at)
end
