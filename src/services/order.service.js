const pool = require("../config/db");

async function createOrder(customerId, amount) {
  const client = await pool.connect();

  try {
    await client.query("BEGIN");

    const orderResult = await client.query(
      `INSERT INTO orders (customer_id, amount, status)
       VALUES ($1, $2, 'CREATED')
       RETURNING id, customer_id, amount, status, created_at`,
      [customerId, amount]
    );

    const order = orderResult.rows[0];

    const payload = {
      orderId: order.id,
      customerId: order.customer_id,
      amount: order.amount,
      status: order.status,
    };

    await client.query(
      `INSERT INTO outbox_events
         (aggregate_type, aggregate_id, aggregate_version, event_type, payload)
       VALUES ($1, $2, $3, $4, $5::jsonb)`,
      ["ORDER", order.id, 1, "ORDER_CREATED", JSON.stringify(payload)]
    );

    await client.query("COMMIT");
    return order;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

module.exports = { createOrder };
