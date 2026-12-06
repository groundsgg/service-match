-- Read a bounded oldest-first snapshot and remove expired tickets from both indexes.
-- KEYS[1] = rating index; KEYS[2] = wait index
-- ARGV[1] = maximum returned tickets; ARGV[2] = maximum inspected IDs

local tickets = {}
local limit = tonumber(ARGV[1])
local ids = redis.call('ZRANGE', KEYS[2], 0, tonumber(ARGV[2]) - 1)

for _, id in ipairs(ids) do
  local ticketKey = 'mm:ticket:' .. id
  local state = redis.call('HGET', ticketKey, 'state')
  if state == 'QUEUED' then
    tickets[#tickets + 1] = redis.call('HGETALL', ticketKey)
    if #tickets == limit then
      break
    end
  elseif not state then
    redis.call('ZREM', KEYS[1], id)
    redis.call('ZREM', KEYS[2], id)
  end
end

return tickets
