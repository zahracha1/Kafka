require('dotenv').config();
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'producer',
  brokers: [process.env.KAFKA_BROKER]
});

const producer = kafka.producer();
const topic = process.env.KAFKA_TOPIC;

async function run() {
  await producer.connect();

  setInterval(async () => {
    const event = {
      deviceId: 'sensor-01',
      temperature: (20 + Math.random() * 10).toFixed(2),
      createdAt: new Date().toISOString()
    };

    await producer.send({
      topic,
      messages: [
        {
          key: event.deviceId,
          value: JSON.stringify(event)
        }
      ]
    });

    console.log("Produced:", event);
  }, 1000);
}

run().catch(console.error);