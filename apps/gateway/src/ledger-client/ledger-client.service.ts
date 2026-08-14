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
const GRPC_DEADLINE_MS = 5000;

type LedgerCoreRpc = {
  [K in keyof LedgerCoreClient]: LedgerCoreClient[K] extends (request: infer R) => Observable<infer Res>
    ? (request: R, metadata?: unknown, options?: { deadline: number }) => Observable<Res>
    : LedgerCoreClient[K];
};

@Injectable()
export class LedgerClientService implements OnModuleInit {
  private ledgerCore!: LedgerCoreClient;

  constructor(@Inject(LEDGER_CORE_CLIENT) private readonly client: ClientGrpc) {}

  onModuleInit(): void {
    this.ledgerCore = this.client.getService<LedgerCoreClient>('LedgerCore');
  }

  private get core(): LedgerCoreRpc {
    return this.ledgerCore as LedgerCoreRpc;
  }

  private rpcOptions(): { deadline: number } {
    return { deadline: Date.now() + GRPC_DEADLINE_MS };
  }

  private async call<T>(observable$: Observable<T>): Promise<T> {
    try {
      return await firstValueFrom(observable$.pipe(timeout(GRPC_DEADLINE_MS)));
    } catch (error) {
      if (error instanceof TimeoutError) {
        throw new HttpException('core unavailable', 503);
      }
      const grpcError = error as GrpcError;
      if (grpcError?.code === GRPC_STATUS_NOT_FOUND) {
        throw new NotFoundException('not found');
      }
      if (grpcError?.code === GRPC_STATUS_INVALID_ARGUMENT) {
        console.error(grpcError.details);
        throw new BadRequestException('invalid argument');
      }
      if (grpcError?.code === GRPC_STATUS_UNAVAILABLE || grpcError?.code === GRPC_STATUS_DEADLINE_EXCEEDED) {
        throw new HttpException('core unavailable', 503);
      }
      throw new HttpException('core request failed', 502);
    }
  }

  getCustomer(customerId: string): Promise<GetCustomerResponse> {
    return this.call(this.core.getCustomer({ customerId }, undefined, this.rpcOptions()));
  }

  getAccount(accountId: string): Promise<GetAccountResponse> {
    return this.call(this.core.getAccount({ accountId }, undefined, this.rpcOptions()));
  }

  listCards(accountId: string): Promise<ListCardsResponse> {
    return this.call(this.core.listCards({ accountId }, undefined, this.rpcOptions()));
  }

  getCard(accountId: string, cardId: string): Promise<GetCardResponse> {
    return this.call(this.core.getCard({ accountId, cardId }, undefined, this.rpcOptions()));
  }

  listTransactions(
    accountId: string,
    opts: { cardId?: string; status?: string; limit?: number; offset?: number },
  ): Promise<ListTransactionsResponse> {
    return this.call(
      this.core.listTransactions(
        {
          accountId,
          cardId: opts.cardId ?? '',
          status: opts.status ?? '',
          limit: opts.limit ?? 0,
          offset: opts.offset ?? 0,
        },
        undefined,
        this.rpcOptions(),
      ),
    );
  }

  getTransaction(accountId: string, authId: string): Promise<GetTransactionResponse> {
    return this.call(this.core.getTransaction({ accountId, authId }, undefined, this.rpcOptions()));
  }

  listStatements(accountId: string): Promise<ListStatementsResponse> {
    return this.call(this.core.listStatements({ accountId }, undefined, this.rpcOptions()));
  }

  getStatement(accountId: string, statementId: string): Promise<GetStatementResponse> {
    return this.call(this.core.getStatement({ accountId, statementId }, undefined, this.rpcOptions()));
  }

  listDisputes(accountId: string): Promise<ListDisputesResponse> {
    return this.call(this.core.listDisputes({ accountId }, undefined, this.rpcOptions()));
  }

  getDispute(accountId: string, disputeId: string): Promise<GetDisputeResponse> {
    return this.call(this.core.getDispute({ accountId, disputeId }, undefined, this.rpcOptions()));
  }

  recordPayment(eventId: string, accountId: string, cardId: string, amount: number, currency = 'BRL'): Promise<RecordPaymentResponse> {
    return this.call(this.core.recordPayment({ eventId, accountId, cardId, amount, currency }, undefined, this.rpcOptions()));
  }

  openDispute(eventId: string, accountId: string, cardId: string, clearId: string): Promise<OpenDisputeResponse> {
    return this.call(this.core.openDispute({ eventId, accountId, cardId, clearId, disputeId: '' }, undefined, this.rpcOptions()));
  }

  startDisputeReview(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.call(this.core.startDisputeReview({ eventId, accountId, disputeId }, undefined, this.rpcOptions()));
  }

  acceptDispute(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.call(this.core.acceptDispute({ eventId, accountId, disputeId }, undefined, this.rpcOptions()));
  }

  rejectDispute(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.call(this.core.rejectDispute({ eventId, accountId, disputeId }, undefined, this.rpcOptions()));
  }
}
