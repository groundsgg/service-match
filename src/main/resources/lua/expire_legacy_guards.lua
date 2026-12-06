-- Bring legacy guards without a TTL into the ticket lifecycle.
-- KEYS = one bounded page of player guard keys obtained with SCAN

for _, guardKey in ipairs(KEYS) do
  -- Another replica may have replaced this guard after the key was scanned.
  -- Inspect the current guard and ticket atomically. New guards already expire.
  if redis.call('PTTL', guardKey) == -1 then
    local ticketKey = 'mm:ticket:' .. redis.call('GET', guardKey)
    local state = redis.call('HGET', ticketKey, 'state')
    if state == 'QUEUED' or state == 'MATCHED' or state == 'PREPARING' then
      local deadline = redis.call('PEXPIRETIME', ticketKey)
      if deadline > 0 then
        redis.call('PEXPIREAT', guardKey, deadline)
      end
    else
      redis.call('DEL', guardKey)
    end
  end
end

return #KEYS
