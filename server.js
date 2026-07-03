const express = require('express');
const Redis = require('ioredis');
const amqp = require('amqplib');

const app = express();
app.use(express.json());

const redis = new Redis({ host: 'localhost', port: 6379 });
let queueChannel = null;

async function connectQueue() {
    try {
        const connection = await amqp.connect('amqp://localhost');
        queueChannel = await connection.createChannel();
        await queueChannel.assertQueue('order_queue', { durable: true });
        console.log("⚡ Connected to RabbitMQ");
    } catch (err) {
        console.error("❌ RabbitMQ Connection Failed:", err);
    }
}
connectQueue();

const flashSaleLuaScript = `
    local current_stock = tonumber(redis.call('get', KEYS[1]))
    if current_stock and current_stock > 0 then
        redis.call('decr', KEYS[1])
        return 1
    else
        return 0
    end
`;

redis.set('item:iphone15:stock', 10);

app.post('/checkout', async (req, res) => {
    const { userId, itemId } = req.body;
    const stockKey = `item:${itemId}:stock`;

    try {
        const result = await redis.eval(flashSaleLuaScript, 1, stockKey);
        if (result === 1) {
            const orderPayload = JSON.stringify({ userId, itemId, timestamp: Date.now() });
            queueChannel.sendToQueue('order_queue', Buffer.from(orderPayload), { persistent: true });
            return res.status(202).json({ success: true, message: "Order accepted!" });
        } else {
            return res.status(410).json({ success: false, message: "Sold out!" });
        }
    } catch (error) {
        console.error(error);
        return res.status(500).json({ success: false, message: "Error" });
    }
});

// THIS LINE KEEPS THE SERVER ALIVE FOREVER LISTENING
app.listen(3000, () => console.log('🚀 Flash Sale API Gateway running on port 3000'));