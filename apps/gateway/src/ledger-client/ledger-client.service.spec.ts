import { Metadata } from '@grpc/grpc-js';
import { HttpException, NotFoundException } from '@nestjs/common';
import { ClientGrpc } from '@nestjs/microservices';
import { of, throwError, TimeoutError } from 'rxjs';
import { LedgerClientService, scopedEventId } from './ledger-client.service';

describe('scopedEventId', () => {
  it('namespaces a key by account and command', () => {
    expect(scopedEventId('acc-1', 'record-payment', 'idem-1')).toBe('acc-1:record-payment:idem-1');
  });

  it('is undefined without a key', () => {
    expect(scopedEventId('acc-1', 'record-payment', undefined)).toBeUndefined();
    expect(scopedEventId('acc-1', 'record-payment', '')).toBeUndefined();
  });

  it('does not collide across accounts or commands sharing the same key', () => {
    expect(scopedEventId('acc-1', 'record-payment', 'shared')).not.toBe(scopedEventId('acc-2', 'record-payment', 'shared'));
    expect(scopedEventId('acc-1', 'record-payment', 'shared')).not.toBe(scopedEventId('acc-1', 'open-dispute', 'shared'));
  });
});

describe('LedgerClientService', () => {
  function serviceWith(ledgerCore: Record<string, jest.Mock>): LedgerClientService {
    const client = { getService: () => ledgerCore } as unknown as ClientGrpc;
    const service = new LedgerClientService(client);
    service.onModuleInit();
    return service;
  }

  it('resolves a successful gRPC call', async () => {
    const service = serviceWith({ getAccount: jest.fn().mockReturnValue(of({ accountId: 'a1' })) });
    await expect(service.getAccount('a1')).resolves.toEqual({ accountId: 'a1' });
  });

  it('passes Metadata not undefined when setting a deadline', async () => {
    const getAccount = jest.fn().mockReturnValue(of({ accountId: 'a1' }));
    const service = serviceWith({ getAccount });
    await service.getAccount('a1');
    expect(getAccount).toHaveBeenCalledWith(
      { accountId: 'a1' },
      expect.any(Metadata),
      expect.objectContaining({ deadline: expect.any(Number) }),
    );
  });

  it('maps NOT_FOUND to a NotFoundException', async () => {
    const service = serviceWith({ getAccount: jest.fn().mockReturnValue(throwError(() => ({ code: 5, details: 'account not found' }))) });
    await expect(service.getAccount('missing')).rejects.toBeInstanceOf(NotFoundException);
  });

  it('maps INVALID_ARGUMENT to a generic BadRequestException', async () => {
    const service = serviceWith({
      recordPayment: jest.fn().mockReturnValue(throwError(() => ({ code: 3, details: 'missing event id' }))),
    });
    await expect(service.recordPayment('', 'a1', 'card-1', 100)).rejects.toMatchObject({
      message: 'invalid argument',
    });
  });

  it('maps DEADLINE_EXCEEDED to a 503 HttpException', async () => {
    const service = serviceWith({ getAccount: jest.fn().mockReturnValue(throwError(() => ({ code: 4 }))) });
    await expect(service.getAccount('a1')).rejects.toMatchObject({ status: 503, message: 'core unavailable' });
  });

  it('maps RxJS TimeoutError to a 503 HttpException', async () => {
    const service = serviceWith({ getAccount: jest.fn().mockReturnValue(throwError(() => new TimeoutError())) });
    await expect(service.getAccount('a1')).rejects.toMatchObject({ message: 'core unavailable' });
  });

  it('maps UNAVAILABLE to a 503 HttpException', async () => {
    const service = serviceWith({ getAccount: jest.fn().mockReturnValue(throwError(() => ({ code: 14 }))) });
    const rejection = service.getAccount('a1');
    await expect(rejection).rejects.toBeInstanceOf(HttpException);
    await rejection.catch((e: HttpException) => {
      expect(e.getStatus()).toBe(503);
      expect(e.message).toBe('core unavailable');
    });
  });
});
