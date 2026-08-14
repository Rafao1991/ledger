import { BadRequestException, HttpException, Inject, Injectable, NotFoundException, OnModuleInit } from '@nestjs/common';
import { ClientGrpc } from '@nestjs/microservices';
import { firstValueFrom, Observable, timeout, TimeoutError } from 'rxjs';
import {
  DisputeActionResponse,
  GetAccountResponse,
  GetCardResponse,
  GetCustomerResponse,
  GetDisputeResponse,
  GetStatementResponse,
  GetTransactionResponse,
  LedgerCoreClient,
  ListCardsResponse,
  ListDisputesResponse,
  ListStatementsResponse,
  ListTransactionsResponse,
  OpenDisputeResponse,
  RecordPaymentResponse,
} from '../generated/ledger/v1/core';
import { LEDGER_CORE_CLIENT } from './ledger-client.constants';

export function scopedEventId(accountId: string, command: string, idempotencyKey?: string): string | undefined {
  if (!idempotencyKey || idempotencyKey.trim().length === 0) return undefined;
  return `${accountId}:${command}:${idempotencyKey}`;
}

interface GrpcError {
  code?: number;
  details?: string;
}

const GRPC_STATUS_INVALID_ARGUMENT = 3;
const GRPC_STATUS_DEADLINE_EXCEEDED = 4;
const GRPC_STATUS_NOT_FOUND = 5;
const GRPC_STATUS_UNAVAILABLE = 14;

@Injectable()
export class LedgerClientService implements OnModuleInit {
  private ledgerCore!: LedgerCoreClient;

  constructor(@Inject(LEDGER_CORE_CLIENT) private readonly client: ClientGrpc) {}

  onModuleInit(): void {
    this.ledgerCore = this.client.getService<LedgerCoreClient>('LedgerCore');
  }

  private async call<T>(observable$: Observable<T>): Promise<T> {
    try {
      return await firstValueFrom(observable$.pipe(timeout(5000)));
    } catch (error) {
      if (error instanceof TimeoutError) {
        throw new HttpException('core unavailable', 503);
      }
      const grpcError = error as GrpcError;
      if (grpcError?.code === GRPC_STATUS_NOT_FOUND) {
        throw new NotFoundException('not found');
      }
      if (grpcError?.code === GRPC_STATUS_INVALID_ARGUMENT) {
        throw new BadRequestException(grpcError.details ?? 'invalid argument');
      }
      if (grpcError?.code === GRPC_STATUS_UNAVAILABLE || grpcError?.code === GRPC_STATUS_DEADLINE_EXCEEDED) {
        throw new HttpException('core unavailable', 503);
      }
      throw new HttpException('core request failed', 502);
    }
  }

  getCustomer(customerId: string): Promise<GetCustomerResponse> {
    return this.call(this.ledgerCore.getCustomer({ customerId }));
  }

  getAccount(accountId: string): Promise<GetAccountResponse> {
    return this.call(this.ledgerCore.getAccount({ accountId }));
  }

  listCards(accountId: string): Promise<ListCardsResponse> {
    return this.call(this.ledgerCore.listCards({ accountId }));
  }

  getCard(accountId: string, cardId: string): Promise<GetCardResponse> {
    return this.call(this.ledgerCore.getCard({ accountId, cardId }));
  }

  listTransactions(
    accountId: string,
    opts: { cardId?: string; status?: string; limit?: number; offset?: number },
  ): Promise<ListTransactionsResponse> {
    return this.call(
      this.ledgerCore.listTransactions({
        accountId,
        cardId: opts.cardId ?? '',
        status: opts.status ?? '',
        limit: opts.limit ?? 0,
        offset: opts.offset ?? 0,
      }),
    );
  }

  getTransaction(accountId: string, authId: string): Promise<GetTransactionResponse> {
    return this.call(this.ledgerCore.getTransaction({ accountId, authId }));
  }

  listStatements(accountId: string): Promise<ListStatementsResponse> {
    return this.call(this.ledgerCore.listStatements({ accountId }));
  }

  getStatement(accountId: string, statementId: string): Promise<GetStatementResponse> {
    return this.call(this.ledgerCore.getStatement({ accountId, statementId }));
  }

  listDisputes(accountId: string): Promise<ListDisputesResponse> {
    return this.call(this.ledgerCore.listDisputes({ accountId }));
  }

  getDispute(accountId: string, disputeId: string): Promise<GetDisputeResponse> {
    return this.call(this.ledgerCore.getDispute({ accountId, disputeId }));
  }

  recordPayment(eventId: string, accountId: string, cardId: string, amount: number, currency = 'BRL'): Promise<RecordPaymentResponse> {
    return this.call(this.ledgerCore.recordPayment({ eventId, accountId, cardId, amount, currency }));
  }

  openDispute(eventId: string, accountId: string, cardId: string, clearId: string): Promise<OpenDisputeResponse> {
    return this.call(this.ledgerCore.openDispute({ eventId, accountId, cardId, clearId, disputeId: '' }));
  }

  startDisputeReview(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.call(this.ledgerCore.startDisputeReview({ eventId, accountId, disputeId }));
  }

  acceptDispute(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.call(this.ledgerCore.acceptDispute({ eventId, accountId, disputeId }));
  }

  rejectDispute(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.call(this.ledgerCore.rejectDispute({ eventId, accountId, disputeId }));
  }
}
