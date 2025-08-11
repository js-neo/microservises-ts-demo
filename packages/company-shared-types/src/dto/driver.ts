export interface Driver {
  id: number;
  name: string;
  phone?: string;
  vehicleId?: string;
}

export interface DriverAssignment {
  orderId: number;
  driver: Driver;
  assignedAt?: string; // ISO timestamp
}
