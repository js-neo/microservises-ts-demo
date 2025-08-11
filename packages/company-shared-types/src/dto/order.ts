// packages/company-shared-types/src/dto/order.ts

import { OrderStatus } from '../enums/order-status';

export interface Location {
  lat: number;
  lng: number;
  address?: string;
}

export interface Order {
  id: number;
  clientId: string;
  pickupLocation: Location;
  status: OrderStatus;
  createdAt: string; // ISO timestamp
  serviceVersion?: string;
  metadata?: Record<string, unknown>;
}
