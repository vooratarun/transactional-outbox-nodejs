require("dotenv").config();

const os = require("os");
const { randomUUID } = require("crypto");
const pool = require("../config/db");
const kafka = require("../config/kafka");

const producer = kafka.producer({ idempotent: true });
const workerId = `${os.hostname()}-${randomUUID()}`;
const leaseSeconds = Math.max(10, Number(process.env.OUTBOX_LEASE_SECONDS || 60));
const pollIntervalMs = Math.max(100, Number(process.env.OUTBOX_POLL_INTERVAL_MS || 1000));
const maxRetries = Math.max(1, Number(process.env.OUTBOX_MAX_RETRIES || 10));
let stopping = false;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function claimEvent() {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    // Claim only an eligible event. A prior event for the same aggregate
    // must be published before a later aggregate version can be claimed.
    const result = await client.query(
      `WITH candidate AS (
         SELECT e.id
         FROM outbox_events e
         WHERE (
             (e.status = 'PENDING' AND e.next_retry_at <= NOW())
             OR
             (e.status = 'PROCESSING' AND e.locked_until < NOW())
           )
           AND NOT EXISTS (
             SELECT 1
             FROM outbox_events earlier
             WHERE earlier.aggregate_type = e.aggregate_type
               AND earlier.aggregate_id = e.aggregate_id
               AND earlier.aggregate_version < e.aggregate_version
               AND earlier.status <> 'PUBLISHED'
           )
         ORDER BY e.created_at, e.id
         LIMIT 1
         FOR UPDATE OF e SKIP LOCKED
       )
       UPDATE outbox_events e
       SET status = 'PROCESSING',
           locked_by = $1,
           locked_until = NOW() + ($2 * INTERVAL '1 second')
       FROM candidate
       WHERE e.id = candidate.id
       RETURNING e.*`,
      [workerId, leaseSeconds]
    );

    await client.query("COMMIT");
    return result.rows[0] || null;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

async function publishEvent(event) {
  await producer.send({
    topic: "orders.events",
    acks: -1,
    messages: [
      {
        key: event.aggregate_id,
        value: JSON.stringify({
          eventId: event.id,
          eventType: event.event_type,
          aggregateType: event.aggregate_type,
          aggregateId: event.aggregate_id,
          aggregateVersion: Number(event.aggregate_version),
          payload: event.payload,
          occurredAt: event.created_at,
        }),
        headers: {
          eventId: event.id,
          eventType: event.event_type,
        },
      },
    ],
  });
}

async function markPublished(eventId) {
  const result = await pool.query(
    `UPDATE outbox_events
     SET status = 'PUBLISHED',
         published_at = NOW(),
         locked_by = NULL,
         locked_until = NULL,
         last_error = NULL
     WHERE id = $1 AND status = 'PROCESSING' AND locked_by = $2`,
    [eventId, workerId]
  );

  if (result.rowCount !== 1) {
    console.warn(`Could not mark ${eventId} published: lease ownership changed`);
  }
}

async function recordFailure(event, error) {
  const nextRetryCount = Number(event.retry_count) + 1;
  const isDead = nextRetryCount >= maxRetries;
  const delaySeconds = Math.min(300, 2 ** Math.min(Number(event.retry_count), 8));

  await pool.query(
    `UPDATE outbox_events
     SET status = $3,
         retry_count = retry_count + 1,
         next_retry_at = NOW() + ($4 * INTERVAL '1 second'),
         locked_by = NULL,
         locked_until = NULL,
         last_error = $5
     WHERE id = $1 AND status = 'PROCESSING' AND locked_by = $2`,
    [
      event.id,
      workerId,
      isDead ? "DEAD" : "PENDING",
      delaySeconds,
      String(error && error.message ? error.message : error).slice(0, 4000),
    ]
  );
}

async function run() {
  await producer.connect();
  console.log(`Outbox worker ${workerId} started`);

  while (!stopping) {
    try {
      const event = await claimEvent();

      if (!event) {
        await sleep(pollIntervalMs);
        continue;
      }

      try {
        await publishEvent(event);
        await markPublished(event.id);
        console.log(`Published outbox event ${event.id}`);
      } catch (error) {
        console.error(`Failed to publish ${event.id}:`, error);
        await recordFailure(event, error);
      }
    } catch (error) {
      console.error("Outbox worker loop error:", error);
      await sleep(2000);
    }
  }
}

async function shutdown(signal) {
  if (stopping) return;
  stopping = true;
  console.log(`${signal} received; shutting down worker`);
  try {
    await producer.disconnect();
  } finally {
    await pool.end();
    process.exit(0);
  }
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

run().catch(async (error) => {
  console.error("Worker startup failed:", error);
  try { await producer.disconnect(); } catch (_) {}
  await pool.end();
  process.exit(1);
});
