-- KEYS[1] = allocation stream
-- ARGV[1] = consumer group
-- ARGV[2] = entry to acknowledge, or '' when sweeping older acknowledgments
-- ARGV[3] = last inspected stream ID (exclusive), or '' to start at the beginning
-- ARGV[4] = sweep budget
-- Returns the next sweep cursor, or '' if the sweep has reached the end.

local stream = KEYS[1]
local group = ARGV[1]
local entryId = ARGV[2]

if entryId ~= '' and redis.call('XACK', stream, group, entryId) == 0 then
  return ''
end

-- The allocator group owns the stream lifecycle. If another group was added,
-- preserve entries so it can still read or reclaim them.
local groups = redis.call('XINFO', 'GROUPS', stream)
if #groups ~= 1 then
  return ''
end

if entryId ~= '' then
  redis.call('XDEL', stream, entryId)
  return ''
end

local groupInfo = groups[1]
local name
local lastDelivered
for i = 1, #groupInfo, 2 do
  if groupInfo[i] == 'name' then
    name = groupInfo[i + 1]
  elseif groupInfo[i] == 'last-delivered-id' then
    lastDelivered = groupInfo[i + 1]
  end
end
if name ~= group or not lastDelivered then
  return ''
end

-- Before this script was introduced, XACK left entries behind. Only examine
-- IDs already delivered to the group, and leave all of its pending IDs intact.
local start = ARGV[3] == '' and '-' or '(' .. ARGV[3]
local limit = tonumber(ARGV[4])
local entries = redis.call('XRANGE', stream, start, lastDelivered, 'COUNT', limit)
for _, entry in ipairs(entries) do
  local id = entry[1]
  if #redis.call('XPENDING', stream, group, id, id, 1) == 0 then
    redis.call('XDEL', stream, id)
  end
end

return #entries == limit and entries[#entries][1] or ''
