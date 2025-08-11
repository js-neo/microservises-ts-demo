// packages/order-service/src/app.ts

import express, { Request, Response } from 'express';
import axios from 'axios';
import { produce } from './kafka.js';
import type {Location, Order} from '@company/shared-types';

const app = express();
app.use(express.json());

app.get('/health', (_req: Request, res: Response) => {
  res.status(200).json({
    status: 'OK',
    timestamp: new Date().toISOString(),
    service: 'order-service',
    version: '2025.07'
  });
});

app.get('/metrics', async (_req: Request, res: Response) => {
  try {
    res.json({
      kafkaStatus: 'connected',
      uptime: process.uptime(),
      memoryUsage: process.memoryUsage()
    });
  } catch (err) {
    res.status(500).json({ error: (err as Error).message });
  }
});

app.post('/orders', async (req: Request, res: Response) => {
  const startTime = Date.now();
  try {
    console.log('Received order creation request');
    const { clientId, pickupLocation } = req.body as { clientId?: string; pickupLocation?: Location };

    if (!clientId || !pickupLocation) {
      return res.status(400).json({
        success: false,
        error: 'Missing required fields: clientId and pickupLocation',
        timestamp: new Date().toISOString()
      });
    }

    const order: Order = {
      id: Date.now(),
      clientId,
      pickupLocation,
      status: 'pending' as any,
      createdAt: new Date().toISOString(),
      serviceVersion: '2025.07'
    };

    console.log('Creating order:', order);

    const kafkaStart = Date.now();
    await produce('order-created', order);
    const kafkaTime = Date.now() - kafkaStart;

    const driverStart = Date.now();
    const driverResponse = await axios.post(
      'http://driver-service:3002/drivers/assign',
      { orderId: order.id },
      { timeout: 5000 }
    );
    const driverTime = Date.now() - driverStart;

    res.json({
      success: true,
      metadata: {
        kafkaLatencyMs: kafkaTime,
        driverServiceLatencyMs: driverTime,
        totalProcessingTimeMs: Date.now() - startTime,
        processedAt: new Date().toISOString()
      },
      order,
      driver: driverResponse.data
    });
  } catch (err) {
    console.error('Error creating order:', err);
    const error = err as any;
    const errorResponse: Record<string, unknown> = {
      success: false,
      error: error?.message ?? String(error),
      timestamp: new Date().toISOString(),
      processingTimeMs: Date.now() - startTime
    };

    if (error?.response) {
      errorResponse['details'] = error.response.data;
    }

    res.status(500).json(errorResponse);
  }
});

const PORT = Number(process.env.PORT ?? 3001);
app.listen(PORT, () => {
  console.log(`Order service started on port ${PORT}`);
  console.log(`Kafka broker: ${process.env.KAFKA_BROKER}`);
  console.log(`Kafka topic: ${process.env.KAFKA_TOPIC_ORDERS}`);
  console.log(`Service version: 2025.07`);
});
