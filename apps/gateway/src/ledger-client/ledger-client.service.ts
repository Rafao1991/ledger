import { Metadata } from '@grpc/grpc-js';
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

type RpcOptions = { deadline: number };
type LedgerCoreRpc = {
  [K in keyof LedgerCoreClient]: LedgerCoreClient[K] extends (request: infer R) => Observable<infer Res>
    ? (request: R, metadata: Metadata, options: RpcOptions) => Observable<Res>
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

  private rpcOptions(): RpcOptions {
    return { deadline: Date.now() + GRPC_DEADLINE_MS };
  }

  /** grpc-js rejects `undefined` metadata when deadline options are also passed. */
  private unary<T>(invoke: (metadata: Metadata, options: RpcOptions) => Observable<T>): Promise<T> {
    return this.call(invoke(new Metadata(), this.rpcOptions()));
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
    return this.unary((metadata, options) => this.core.getCustomer({ customerId }, metadata, options));
  }

  getAccount(accountId: string): Promise<GetAccountResponse> {
    return this.unary((metadata, options) => this.core.getAccount({ accountId }, metadata, options));
  }

  listCards(accountId: string): Promise<ListCardsResponse> {
    return this.unary((metadata, options) => this.core.listCards({ accountId }, metadata, options));
  }

  getCard(accountId: string, cardId: string): Promise<GetCardResponse> {
    return this.unary((metadata, options) => this.core.getCard({ accountId, cardId }, metadata, options));
  }

  listTransactions(
    accountId: string,
    opts: { cardId?: string; status?: string; limit?: number; offset?: number },
  ): Promise<ListTransactionsResponse> {
    return this.unary((metadata, options) =>
      this.core.listTransactions(
        {
          accountId,
          cardId: opts.cardId ?? '',
          status: opts.status ?? '',
          limit: opts.limit ?? 0,
          offset: opts.offset ?? 0,
        },
        metadata,
        options,
      ),
    );
  }

  getTransaction(accountId: string, authId: string): Promise<GetTransactionResponse> {
    return this.unary((metadata, options) => this.core.getTransaction({ accountId, authId }, metadata, options));
  }

  listStatements(accountId: string): Promise<ListStatementsResponse> {
    return this.unary((metadata, options) => this.core.listStatements({ accountId }, metadata, options));
  }

  getStatement(accountId: string, statementId: string): Promise<GetStatementResponse> {
    return this.unary((metadata, options) => this.core.getStatement({ accountId, statementId }, metadata, options));
  }

  listDisputes(accountId: string): Promise<ListDisputesResponse> {
    return this.unary((metadata, options) => this.core.listDisputes({ accountId }, metadata, options));
  }

  getDispute(accountId: string, disputeId: string): Promise<GetDisputeResponse> {
    return this.unary((metadata, options) => this.core.getDispute({ accountId, disputeId }, metadata, options));
  }

  recordPayment(eventId: string, accountId: string, cardId: string, amount: number, currency = 'BRL'): Promise<RecordPaymentResponse> {
    return this.unary((metadata, options) =>
      this.core.recordPayment({ eventId, accountId, cardId, amount, currency }, metadata, options),
    );
  }

  openDispute(eventId: string, accountId: string, cardId: string, clearId: string): Promise<OpenDisputeResponse> {
    return this.unary((metadata, options) =>
      this.core.openDispute({ eventId, accountId, cardId, clearId, disputeId: '' }, metadata, options),
    );
  }

  startDisputeReview(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.unary((metadata, options) => this.core.startDisputeReview({ eventId, accountId, disputeId }, metadata, options));
  }

  acceptDispute(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.unary((metadata, options) => this.core.acceptDispute({ eventId, accountId, disputeId }, metadata, options));
  }

  rejectDispute(eventId: string, accountId: string, disputeId: string): Promise<DisputeActionResponse> {
    return this.unary((metadata, options) => this.core.rejectDispute({ eventId, accountId, disputeId }, metadata, options));
  }
}
