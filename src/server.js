require("dotenv").config();

const express = require("express");
const { randomUUID } = require("crypto");
const { createOrder } = require("./services/order.service");
const pool = require("./config/db");

const app = express();
app.use(express.json());

app.post("/orders", async (req, res) => {
  const { customerId, amount } = req.body || {};

  if (!customerId || !Number.isFinite(Number(amount)) || Number(amount) < 0) {
    return res.status(400).json({
      message: "customerId and a non-negative numeric amount are required",
    });
  }

  try {
    const order = await createOrder(customerId, Number(amount));
    return res.status(201).json({ message: "Order created", data: order });
  } catch (error) {
    console.error("Create order failed:", error);
    return res.status(500).json({ message: "Order creation failed" });
  }
});

const port = Number(process.env.PORT || 3000);
const server = app.listen(port, () => {
  console.log(`Order API listening on port ${port}`);
});

async function shutdown(signal) {
  console.log(`${signal} received; shutting down`);
  server.close(async () => {
    await pool.end();
    process.exit(0);
  });
  setTimeout(() => process.exit(1), 10000).unref();
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
