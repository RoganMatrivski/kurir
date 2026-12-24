-- Writes a run's status, unless that would move the run backwards. An old
-- ticket can be delivered again after its run has already moved on.
--
-- KEYS: status:<root>, runs
-- ARGV: status JSON, step index, "1" if this step was just queued, root, now, seconds to keep
local old = redis.call('GET', KEYS[1])
if old then
    old = cjson.decode(old)
    local index = tonumber(ARGV[2])
    local over = old.state == 'finished' or old.state == 'fatal' or old.state == 'dead'
    if over or old.index > index or (ARGV[3] == '1' and old.index == index) then
        return 0
    end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[6])
redis.call('ZADD', KEYS[2], ARGV[5], ARGV[4])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', tonumber(ARGV[5]) - tonumber(ARGV[6]))
return 1
