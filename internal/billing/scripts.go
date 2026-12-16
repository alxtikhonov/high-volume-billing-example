package billing

const startCallLua = `
-- KEYS[1]: balance key (balance:caller_id)
-- ARGV[1]: max cost to reserve
-- ARGV[2]: session ID
-- ARGV[3]: rate per minute
-- ARGV[4]: callee ID
-- ARGV[5]: start timestamp

local balance = redis.call('GET', KEYS[1])
if not balance then
    return 0
end

balance = tonumber(balance)
if balance < tonumber(ARGV[1]) then
    return 0
end

-- Reserve funds. INCRBYFLOAT with a negated amount is used because rates
-- and therefore reservations are fractional, while DECRBY only accepts integers.
redis.call('INCRBYFLOAT', KEYS[1], -tonumber(ARGV[1]))

-- Store session data
local session = {
    session_id = ARGV[2],
    caller_id = string.match(KEYS[1], "balance:(.+)"),
    callee_id = ARGV[4],
    rate = tonumber(ARGV[3]),
    started_at = tonumber(ARGV[5]),
    max_cost = tonumber(ARGV[1])
}

redis.call('SET', 'session:' .. ARGV[2], cjson.encode(session))
redis.call('EXPIRE', 'session:' .. ARGV[2], 86400) -- 24h TTL

return 1
`

const endCallLua = `
-- KEYS[1]: session key
-- KEYS[2]: balance key
-- ARGV[1]: actual cost
-- ARGV[2]: end timestamp
-- ARGV[3]: duration seconds

local session_json = redis.call('GET', KEYS[1])
if not session_json then
    return 0
end

local session = cjson.decode(session_json)
local reserved = session.max_cost
local to_refund = reserved - tonumber(ARGV[1])

-- Refund unused amount
if to_refund > 0 then
    redis.call('INCRBYFLOAT', KEYS[2], to_refund)
end

-- Delete session
redis.call('DEL', KEYS[1])

-- Publish to stream for async processing
local cdr = {
    session_id = session.session_id,
    caller_id = session.caller_id,
    callee_id = session.callee_id,
    start_time = session.started_at,
    end_time = tonumber(ARGV[2]),
    duration_sec = tonumber(ARGV[3]),
    cost = tonumber(ARGV[1]),
    rate_applied = session.rate
}

redis.call('XADD', 'cdr_stream', '*', 'payload', cjson.encode(cdr))

return 1
`
