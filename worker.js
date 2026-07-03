const amqp = require('amqplib');

async function startWorker() {
    try {
        // Connect to RabbitMQ container running locally in your Codespace
        const connection = await amqp.connect('amqp://localhost');
        const channel = await connection.createChannel();
        
        // Ensure the queue exists before reading from it
        await channel.assertQueue('order_queue', { durable: true });
        
        // This tells RabbitMQ to only give the worker 1 order at a time.
        // It prevents your database from being overwhelmed during a massive rush.
        channel.prefetch(1); 
        
        console.log("👷 Background Worker is alive and waiting for incoming orders...");

        // Start listening to the queue
        channel.consume('order_queue', async (msg) => {
            if (msg !== null) {
                // Parse the order details sent over by server.js
                const order = JSON.parse(msg.content.toString());
                console.log(`\n📦 [QUEUE JOB] Pulling order from queue -> User: ${order.userId} | Item: ${order.itemId}`);

                // Simulate writing the order to a database (takes 500 milliseconds)
                await new Promise(resolve => setTimeout(resolve, 500)); 
                
                console.log(`✅ [DATABASE SUCCESS] Safely saved User ${order.userId}'s purchase to the primary SQL Database!`);

                // Acknowledge to RabbitMQ that the job is perfectly done so it can delete it from memory
                channel.ack(msg);
            }
        });
    } catch (err) {
        console.error("❌ Worker failed to connect to RabbitMQ:", err);
    }
}

// Kick off the background process
startWorker();