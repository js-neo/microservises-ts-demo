// packages/driver-service/src/app.ts

import express, { Request, Response } from 'express';
import { consume } from './kafka.js';
import type { Order } from '@company/shared-types';

const app = express();
app.use(express.json());

app.post('/drivers/assign', (req: Request, res: Response) => {
  const { orderId } = req.body as { orderId?: number };
  if (!orderId) {
    return res.status(400).json({ error: 'orderId is required' });
  }

  const response = {
    orderId,
    driver: {
      id: 123,
      name: 'John Doe'
    }
  };

  console.log('Assigning driver:', response);
  res.json(response);
});

consume(process.env.KAFKA_TOPIC_ORDERS ?? 'order-created', async (message: Order) => {
  try {
    console.log(`DriverService: Processing order ${message.id}`);
  } catch (err) {
    console.error('Error in driver consumer callback:', (err as Error).message);
  }
});

const PORT = Number(process.env.PORT ?? 3002);
app.listen(PORT, () => {
  console.log(`Driver service started on port ${PORT}`);
  console.log(`Kafka broker: ${process.env.KAFKA_BROKER}`);
  console.log(`Kafka topic: ${process.env.KAFKA_TOPIC_ORDERS}`);
});
