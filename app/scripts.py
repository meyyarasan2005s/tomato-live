"""Lua scripts. Redis runs each one atomically, so every check-then-write below is
race free across any number of API processes and dispatch workers.

Keys
  user:{id}              profile hash
  order:{id}             order hash
  order:{id}:tried       riders already offered this order in the current round
  offer:{id}             offer hash (pending|accepted|expired|rejected|cancelled)
  offers:expiry          zset offer_id -> deadline
  rider:{id}:slots       orders holding capacity (pending offers + assigned)
  rider:{id}:assigned    orders the rider accepted and has not delivered
  rider:{id}:offers      pending offer ids
  riders:geo / :seen     GEO index and last-ping time of online riders
  dispatch:stream        work queue; dispatch:delayed = retry schedule
  orders:waiting         READY orders with no rider yet (surge signal)
"""

_COMMON = """
local function ev(order_id, kind)
  redis.call('PUBLISH', 'events', cjson.encode({order_id=order_id, type=kind}))
end
local function close_offer(offer_id, state)
  local k = 'offer:' .. offer_id
  if redis.call('HGET', k, 'status') ~= 'pending' then return false end
  local order_id = redis.call('HGET', k, 'order_id')
  local rider = redis.call('HGET', k, 'rider_id')
  redis.call('HSET', k, 'status', state)
  redis.call('ZREM', 'offers:expiry', offer_id)
  redis.call('SREM', 'rider:' .. rider .. ':offers', offer_id)
  redis.call('SREM', 'rider:' .. rider .. ':slots', order_id)
  redis.call('HDEL', 'order:' .. order_id, 'offer_id')
  return order_id
end
"""

# ARGV: idem_key, body_hash, order_id, field, value, ...
CREATE_ORDER = """
local prev = redis.call('GET', ARGV[1])
if prev then
  local d = cjson.decode(prev)
  if d.hash ~= ARGV[2] then return {'CONFLICT', ''} end
  return {'REPLAY', d.order_id}
end
local key = 'order:' .. ARGV[3]
for i = 4, #ARGV, 2 do redis.call('HSET', key, ARGV[i], ARGV[i+1]) end
redis.call('SET', ARGV[1], cjson.encode({hash=ARGV[2], order_id=ARGV[3]}), 'EX', 86400)
redis.call('ZADD', 'orders:all', redis.call('HGET', key, 'created_at'), ARGV[3])
redis.call('ZADD', 'customer:' .. redis.call('HGET', key, 'customer_id') .. ':orders',
           redis.call('HGET', key, 'created_at'), ARGV[3])
return {'CREATED', ARGV[3]}
"""

# ARGV: order_id, target, now, actor_role, actor_id
TRANSITION = _COMMON + """
local id, to, now, role, actor = ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5]
local key = 'order:' .. id
local o = redis.call('HMGET', key, 'status', 'rider_id', 'offer_id', 'payment_status', 'customer_id', 'restaurant_id')
local from, rider = o[1], o[2]
if not from then return 'NOT_FOUND' end

local allowed = false
if role == 'admin' then allowed = true
elseif role == 'restaurant' then allowed = o[6] == actor and (to == 'ACCEPTED' or to == 'READY' or to == 'CANCELLED')
elseif role == 'rider' then allowed = rider == actor and (to == 'PICKED_UP' or to == 'DELIVERED')
elseif role == 'customer' then allowed = o[5] == actor and to == 'CANCELLED' end
if not allowed then return 'FORBIDDEN' end

local legal = {PLACED={ACCEPTED=1, CANCELLED=1}, ACCEPTED={READY=1, CANCELLED=1},
               READY={PICKED_UP=1, CANCELLED=1}, PICKED_UP={DELIVERED=1}, DELIVERED={}, CANCELLED={}}
if not legal[from][to] then return 'ILLEGAL:' .. from end
if to == 'CANCELLED' and role == 'customer' and from ~= 'PLACED' then return 'TOO_LATE_TO_CANCEL' end
if to == 'ACCEPTED' and o[4] ~= 'PAID' then return 'PAYMENT_REQUIRED' end
if to == 'PICKED_UP' and not rider then return 'NO_RIDER' end

redis.call('HSET', key, 'status', to, string.lower(to) .. '_at', now)
if to == 'READY' then
  redis.call('ZADD', 'orders:waiting', now, id)
  redis.call('XADD', 'dispatch:stream', '*', 'order_id', id)
end
if to == 'CANCELLED' or to == 'DELIVERED' then
  if o[3] then close_offer(o[3], 'cancelled') end
  if rider then
    redis.call('SREM', 'rider:' .. rider .. ':slots', id)
    redis.call('SREM', 'rider:' .. rider .. ':assigned', id)
  end
  redis.call('ZREM', 'orders:waiting', id)
  redis.call('DEL', key .. ':tried')
  if to == 'CANCELLED' and o[4] == 'PAID' then redis.call('HSET', key, 'payment_status', 'REFUND_PENDING') end
end
ev(id, 'status')
return 'OK'
"""

# ARGV: order_id, offer_id, now, radius_m, offline_after, timeout, retry, detour, surge_detour
DISPATCH = _COMMON + """
local id, offer_id = ARGV[1], ARGV[2]
local now, radius, offline = tonumber(ARGV[3]), ARGV[4], tonumber(ARGV[5])
local key = 'order:' .. id
local o = redis.call('HMGET', key, 'status', 'rider_id', 'offer_id', 'pick_lat', 'pick_lng', 'drop_lat', 'drop_lng', 'restaurant_id')
if o[1] ~= 'READY' or o[2] or o[3] then return 'SKIP' end

local found = redis.call('GEOSEARCH', 'riders:geo', 'FROMLONLAT', o[5], o[4], 'BYRADIUS', radius, 'm', 'ASC', 'WITHDIST')
local online = redis.call('ZCARD', 'riders:seen')
local surge = redis.call('ZCARD', 'orders:waiting') > math.max(online, 1)
local detour = tonumber(surge and ARGV[9] or ARGV[8])

local function km(a, b, c, d)
  local x = (tonumber(d) - tonumber(b)) * math.cos(math.rad((tonumber(a) + tonumber(c)) / 2))
  local y = tonumber(c) - tonumber(a)
  return math.sqrt(x*x + y*y) * 111.32
end
-- batching: same restaurant, not yet picked up, drops within 2 km of each other
local function compatible(rider)
  local held = redis.call('SMEMBERS', 'rider:' .. rider .. ':assigned')
  if #held == 0 then return false end
  for _, other in ipairs(held) do
    local h = redis.call('HMGET', 'order:' .. other, 'status', 'restaurant_id', 'drop_lat', 'drop_lng')
    if h[1] ~= 'READY' or h[2] ~= o[8] or km(o[6], o[7], h[3], h[4]) > 2 then return false end
  end
  return true
end

local chosen, nearest_dist
for _, hit in ipairs(found) do
  local rider, dist = hit[1], tonumber(hit[2])
  if nearest_dist and dist > nearest_dist + detour then break end
  local seen = tonumber(redis.call('ZSCORE', 'riders:seen', rider) or '0')
  if now - seen < offline and redis.call('SISMEMBER', key .. ':tried', rider) == 0 then
    local cap = tonumber(redis.call('HGET', 'user:' .. rider, 'capacity') or '0')
    if redis.call('SCARD', 'rider:' .. rider .. ':slots') < cap then
      if not chosen then chosen, nearest_dist = rider, dist end
      if compatible(rider) then chosen = rider break end
    end
  end
end

if not chosen then
  redis.call('DEL', key .. ':tried')
  redis.call('HINCRBY', key, 'no_rider_count', 1)
  redis.call('ZADD', 'dispatch:delayed', now + tonumber(ARGV[7]), id)
  return 'NO_RIDER'
end

local deadline = now + tonumber(ARGV[6])
redis.call('HSET', 'offer:' .. offer_id, 'order_id', id, 'rider_id', chosen, 'status', 'pending', 'expires_at', deadline)
redis.call('EXPIRE', 'offer:' .. offer_id, 86400)
redis.call('ZADD', 'offers:expiry', deadline, offer_id)
redis.call('SADD', 'rider:' .. chosen .. ':offers', offer_id)
redis.call('SADD', 'rider:' .. chosen .. ':slots', id)
redis.call('SADD', key .. ':tried', chosen)
redis.call('HSET', key, 'offer_id', offer_id)
ev(id, 'offer')
return chosen
"""

# ARGV: offer_id, rider_id, now
ACCEPT = _COMMON + """
local offer_id, rider, now = ARGV[1], ARGV[2], tonumber(ARGV[3])
local f = redis.call('HMGET', 'offer:' .. offer_id, 'rider_id', 'status', 'order_id', 'expires_at')
if f[1] ~= rider then return {'NOT_FOUND', ''} end
local id = f[3]
local key = 'order:' .. id
if f[2] == 'accepted' and redis.call('HGET', key, 'rider_id') == rider then return {'OK', id} end
if f[2] ~= 'pending' then return {'EXPIRED', id} end
if now >= tonumber(f[4]) then
  close_offer(offer_id, 'expired')
  redis.call('HINCRBY', key, 'offer_timeouts', 1)
  redis.call('XADD', 'dispatch:stream', '*', 'order_id', id)
  return {'EXPIRED', id}
end
local o = redis.call('HMGET', key, 'status', 'rider_id', 'offer_id')
if o[1] ~= 'READY' or o[2] or o[3] ~= offer_id then return {'EXPIRED', id} end
redis.call('HSET', 'offer:' .. offer_id, 'status', 'accepted')
redis.call('ZREM', 'offers:expiry', offer_id)
redis.call('SREM', 'rider:' .. rider .. ':offers', offer_id)
redis.call('HSET', key, 'rider_id', rider, 'assigned_at', now)
redis.call('HDEL', key, 'offer_id')
redis.call('SADD', 'rider:' .. rider .. ':assigned', id)
redis.call('ZREM', 'orders:waiting', id)
ev(id, 'assigned')
return {'OK', id}
"""

# ARGV: offer_id, state (expired|rejected), now, rider_id ('' for the timer)
RELEASE_OFFER = _COMMON + """
local f = redis.call('HMGET', 'offer:' .. ARGV[1], 'rider_id', 'expires_at', 'status')
if not f[1] then redis.call('ZREM', 'offers:expiry', ARGV[1]) return 'NOT_FOUND' end
if ARGV[4] ~= '' and f[1] ~= ARGV[4] then return 'NOT_FOUND' end
if ARGV[2] == 'expired' and tonumber(ARGV[3]) < tonumber(f[2]) then return 'EARLY' end
local id = close_offer(ARGV[1], ARGV[2])
if not id then redis.call('ZREM', 'offers:expiry', ARGV[1]) return 'GONE' end
if ARGV[2] == 'expired' then redis.call('HINCRBY', 'order:' .. id, 'offer_timeouts', 1) end
redis.call('XADD', 'dispatch:stream', '*', 'order_id', id)
return 'OK'
"""

# ARGV: now   (moves due retries onto the queue)
PROMOTE_DELAYED = """
local due = redis.call('ZRANGEBYSCORE', 'dispatch:delayed', '-inf', ARGV[1], 'LIMIT', 0, 200)
for _, id in ipairs(due) do
  redis.call('ZREM', 'dispatch:delayed', id)
  redis.call('XADD', 'dispatch:stream', '*', 'order_id', id)
end
return #due
"""

# ARGV: cutoff, reassign(0|1)
SWEEP_OFFLINE = _COMMON + """
local gone = redis.call('ZRANGEBYSCORE', 'riders:seen', '-inf', ARGV[1], 'LIMIT', 0, 500)
for _, rider in ipairs(gone) do
  redis.call('ZREM', 'riders:seen', rider)
  redis.call('ZREM', 'riders:geo', rider)
  for _, id in ipairs(redis.call('SMEMBERS', 'rider:' .. rider .. ':assigned')) do
    local key = 'order:' .. id
    redis.call('HSET', key, 'rider_went_offline', '1')
    if ARGV[2] == '1' and redis.call('HGET', key, 'status') == 'READY' then
      redis.call('HDEL', key, 'rider_id', 'assigned_at')
      redis.call('SREM', 'rider:' .. rider .. ':assigned', id)
      redis.call('SREM', 'rider:' .. rider .. ':slots', id)
      redis.call('ZADD', 'orders:waiting', ARGV[1], id)
      redis.call('XADD', 'dispatch:stream', '*', 'order_id', id)
    end
    ev(id, 'status')
  end
end
return #gone
"""

# ARGV: event_id, order_id, amount, now, auto_accept(0|1)
PAYMENT = _COMMON + """
if redis.call('EXISTS', 'webhook:' .. ARGV[1]) == 1 then return 'DUPLICATE' end
local key = 'order:' .. ARGV[2]
local o = redis.call('HMGET', key, 'status', 'total', 'payment_status')
if not o[1] then return 'NOT_FOUND' end
if math.abs(tonumber(o[2]) - tonumber(ARGV[3])) > 0.005 then return 'AMOUNT_MISMATCH' end
redis.call('SET', 'webhook:' .. ARGV[1], ARGV[2], 'EX', 2592000)
if o[3] ~= 'PENDING' then return 'ALREADY_PAID' end
if o[1] == 'CANCELLED' then
  redis.call('HSET', key, 'payment_status', 'REFUND_PENDING')
  return 'OK'
end
redis.call('HSET', key, 'payment_status', 'PAID', 'paid_at', ARGV[4])
if ARGV[5] == '1' then redis.call('HSET', key, 'status', 'ACCEPTED', 'accepted_at', ARGV[4]) end
ev(ARGV[2], 'status')
return 'OK'
"""

# ARGV: key, window_seconds
RATE = """
local n = redis.call('INCR', ARGV[1])
if n == 1 then redis.call('EXPIRE', ARGV[1], ARGV[2]) end
return n
"""
