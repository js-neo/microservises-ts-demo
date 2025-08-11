export interface DomainError {
  code: string;
  message: string;
  details?: Record<string, unknown>;
}
