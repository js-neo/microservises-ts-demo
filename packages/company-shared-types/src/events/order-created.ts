import type { Order } from '../dto/order';

export interface EventMetadata {
  traceId?: string;
  source?: string;
  timestamp?: string; // ISO
  [key: string]: unknown;
}

export interface OrderCreatedEvent {
  type: 'order.created';
  payload: Order;
  metadata?: EventMetadata;
}
