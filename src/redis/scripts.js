const client = require('./client');

// KEYS[1] = available_seats:{eventId}
// KEYS[2] = queue:{eventId}
// ARGV[1] = userId
// ARGV[2] = arrival timestamp (ms)
//
// Returns:
//   {1, remaining}      -> reservation granted; caller must persist HELD row
//   {0, "queued", rank} -> sold out; user added to queue at 1-indexed rank
//   {0, "already_queued", rank} -> already in queue, returning current rank
//
// The decrement + queue insert are a single atomic Redis operation, so two
// requests cannot both observe "1 seat left" and both succeed. This is the
// core correctness guarantee of the whole system.
const RESERVE_OR_QUEUE = `
  local remaining = tonumber(redis.call('GET', KEYS[1]) or '0')
  if remaining > 0 then
    local left = redis.call('DECR', KEYS[1])
    if left < 0 then
      redis.call('SET', KEYS[1], 0)
      -- Lost the race; fall through to queueing
    else
      return {1, left}
    end
  end
  local existing = redis.call('ZSCORE', KEYS[2], ARGV[1])
  if existing then
    local rank = redis.call('ZRANK', KEYS[2], ARGV[1])
    return {0, 'already_queued', rank + 1}
  end
  redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
  local rank = redis.call('ZRANK', KEYS[2], ARGV[1])
  return {0, 'queued', rank + 1}
`;

// KEYS[1] = available_seats:{eventId}
// KEYS[2] = queue:{eventId}
// ARGV[1] = maxToPromote (integer)
//
// Called by the sweeper when a hold expires or is cancelled and the seat
// needs to be returned to inventory. If the queue has waiters, promote the
// earliest one(s) atomically instead of just incrementing.
//
// Returns list of promoted userIds (may be empty).
const RELEASE_AND_PROMOTE = `
  local released = 0
  local promoted = {}
  for i = 1, tonumber(ARGV[1]) do
    local head = redis.call('ZRANGE', KEYS[2], 0, 0)
    if #head == 0 then
      released = released + 1
    else
      redis.call('ZREM', KEYS[2], head[1])
      table.insert(promoted, head[1])
    end
  end
  if released > 0 then
    redis.call('INCRBY', KEYS[1], released)
  end
  return promoted
`;

let reserveSha;
let releaseSha;

async function loadScripts() {
  [reserveSha, releaseSha] = await Promise.all([
    client.script('LOAD', RESERVE_OR_QUEUE),
    client.script('LOAD', RELEASE_AND_PROMOTE),
  ]);
  return { reserveSha, releaseSha };
}

async function evalWithFallback(sha, source, numKeys, ...args) {
  try {
    return await client.evalsha(sha, numKeys, ...args);
  } catch (err) {
    if (err && err.message && err.message.includes('NOSCRIPT')) {
      const newSha = await client.script('LOAD', source);
      return client.evalsha(newSha, numKeys, ...args);
    }
    throw err;
  }
}

async function reserveOrQueue(eventId, userId, arrivalMs = Date.now()) {
  if (!reserveSha) await loadScripts();
  return evalWithFallback(
    reserveSha,
    RESERVE_OR_QUEUE,
    2,
    `available_seats:${eventId}`,
    `queue:${eventId}`,
    String(userId),
    String(arrivalMs),
  );
}

async function releaseAndPromote(eventId, count = 1) {
  if (!releaseSha) await loadScripts();
  return evalWithFallback(
    releaseSha,
    RELEASE_AND_PROMOTE,
    2,
    `available_seats:${eventId}`,
    `queue:${eventId}`,
    String(count),
  );
}

async function queueRank(eventId, userId) {
  const rank = await client.zrank(`queue:${eventId}`, String(userId));
  return rank == null ? null : rank + 1;
}

async function queueLength(eventId) {
  return client.zcard(`queue:${eventId}`);
}

async function availableSeats(eventId) {
  const v = await client.get(`available_seats:${eventId}`);
  return v == null ? null : parseInt(v, 10);
}

module.exports = {
  loadScripts,
  reserveOrQueue,
  releaseAndPromote,
  queueRank,
  queueLength,
  availableSeats,
  _sources: { RESERVE_OR_QUEUE, RELEASE_AND_PROMOTE },
};
