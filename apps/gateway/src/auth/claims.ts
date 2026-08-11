export interface Claims {
  customerId: string;
  accountId?: string;
  roles: Set<string>;
}
