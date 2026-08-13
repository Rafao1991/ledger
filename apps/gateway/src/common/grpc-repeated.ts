/** gRPC-js omits empty repeated fields; normalize before calling .map(). */
export function grpcRepeated<T>(items: T[] | undefined | null): T[] {
  return items ?? [];
}
