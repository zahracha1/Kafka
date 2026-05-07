require('dotenv').config();
const { Kafka } = require('kafkajs');
const pool = require('./db');

const kafka = new Kafka({
  clientId: 'consumer',
  brokers: [process.env.KAFKA_BROKER]
});

const consumer = kafka.consumer({ groupId: 'tp9-group' });
const topic = process.env.KAFKA_TOPIC;

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const payload = JSON.parse(message.value.toString());

      await pool.query(
        `INSERT INTO kafka_messages(topic, partition, offset, message_key, payload)
         VALUES ($1,$2,$3,$4,$5)`,
        [
          topic,
          partition,
          message.offset,
          message.key.toString(),
          payload
        ]
      );

      console.log("Saved:", payload);
    }
  });
}

run().catch(console.error);