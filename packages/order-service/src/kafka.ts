// packages/order-service/src/kafka.ts

import { Kafka, Partitioners, logLevel, Producer } from 'kafkajs';
import type { Order } from '@company/shared-types';

const kafka = new Kafka({
  brokers: [process.env.KAFKA_BROKER ?? 'kafka:9092'],
  logLevel: logLevel.ERROR,
  retry: {
    initialRetryTime: 5000,
    retries: 10,
    maxRetryTime: 60000,
    factor: 0.2,
    multiplier: 1.5
  }
});

const producer: Producer = kafka.producer({
  createPartitioner: Partitioners.DefaultPartitioner,
  allowAutoTopicCreation: true,
  idempotent: process.env.KAFKA_PRODUCER_IDEMPOTENCE === 'true',
  transactionTimeout: 30000
});

let isConnected = false;
let connectionPromise: Promise<void> | null = null;

async function ensureConnection(): Promise<void> {
  if (isConnected) return;

  if (!connectionPromise) {
    connectionPromise = (async () => {
      try {
        console.log('Connecting to Kafka producer...');
        await producer.connect();
        isConnected = true;
        console.log('Kafka producer connected successfully');
      } catch (err) {
        console.error('Failed to connect to Kafka:', err);
        isConnected = false;
        connectionPromise = null;
        throw err;
      }
    })();
  }

  return connectionPromise;
}

export async function produce(topic: string | undefined, message: Order) {
  const usedTopic = topic ?? process.env.KAFKA_TOPIC_ORDERS ?? 'order-created';
  try {
    await ensureConnection();

    const result = await producer.send({
      topic: usedTopic,
      messages: [
        {
          value: JSON.stringify(message),
          timestamp: String(Date.now())
        }
      ],
      acks: -1
    });

    console.log(`Produced message to topic ${usedTopic}`, {
      message,
      result: {
        topicName: result[0].topicName,
        partition: result[0].partition,
        offset: result[0].offset
      }
    });

    return result;
  } catch (err) {
    console.error('Error producing message:', {
      error: (err as Error).message,
      stack: (err as Error).stack,
      topic: usedTopic,
      message
    });

    const name = (err as any)?.name;
    if (name === 'KafkaJSConnectionError' || name === 'KafkaJSNonRetriableError') {
      isConnected = false;
      connectionPromise = null;
    }

    throw err;
  }
}

process.on('SIGTERM', async () => {
  try {
    if (isConnected) {
      await producer.disconnect();
      console.log('Kafka producer disconnected gracefully');
    }
  } catch (err) {
    console.error('Error disconnecting producer:', err);
  } finally {
    process.exit(0);
  }
});
