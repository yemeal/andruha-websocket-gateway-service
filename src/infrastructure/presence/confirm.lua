if redis.call('GET', claim) ~= ARGV[1] then return end
for i = 2, #ARGV, 2 do
    if tonumber(redis.call('ZSCORE', pending, ARGV[i])) == tonumber(ARGV[i + 1]) then
        redis.call('ZREM', pending, ARGV[i])
    end
end
redis.call('DEL', claim)
