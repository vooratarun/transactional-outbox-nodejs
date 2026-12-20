// Example consumer-side transaction. Adapt the business update to your service.
// The inbox insert and the business operation MUST share one DB transaction.

async function processOrderCreated(pool, event) {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const inserted = await client.query(
      `INSERT INTO processed_events (event_id)
       VALUES ($1)
       ON CONFLICT (event_id) DO NOTHING
       RETURNING event_id`,
      [event.eventId]
    );

    if (inserted.rowCount === 0) {
      await client.query("COMMIT");
      return { duplicate: true };
    }

    // Replace this with the consumer's actual business operation.
    // Example:
    // await client.query(
    //   "UPDATE inventory SET reserved = reserved + 1 WHERE product_id = $1",
    //   [event.payload.productId]
    // );

    await client.query("COMMIT");
    return { duplicate: false };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

module.exports = { processOrderCreated };
