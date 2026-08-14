import { Body, Controller, Get, Param, Post, Query, Res } from '@nestjs/common';
import type { Response } from 'express';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { AuthzService } from '../authz/authz.service';
import { IdempotencyKey } from '../common/idempotency-key.decorator';
import { requireIdempotencyKey } from '../common/idempotency';
import { respondWithOutcome } from '../common/respond-with-outcome';
import { requireCardId, requireClearId } from '../common/write-body';
import { LedgerClientService, scopedEventId } from '../ledger-client/ledger-client.service';
import { grpcRepeated } from '../common/grpc-repeated';
import { mapDispute, mapDisputeOutcome } from '../ledger-client/response-mappers';

interface OpenDisputeBody {
  card_id: string;
  clear_id: string;
}

@Controller('v1/disputes')
export class DisputesController {
  constructor(
    private readonly authz: AuthzService,
    private readonly ledgerClient: LedgerClientService,
  ) {}

  @Get()
  async listDisputes(@CurrentClaims() claims: Claims, @Query('account_id') queryAccountId?: string) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.listDisputes(accountId);
    return { disputes: grpcRepeated(response.disputes).map(mapDispute) };
  }

  @Get(':disputeId')
  async getDispute(
    @CurrentClaims() claims: Claims,
    @Param('disputeId') disputeId: string,
    @Query('account_id') queryAccountId?: string,
  ) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.getDispute(accountId, disputeId);
    return mapDispute(response.dispute!);
  }

  @Post()
  async openDispute(
    @CurrentClaims() claims: Claims,
    @Query('account_id') queryAccountId: string | undefined,
    @IdempotencyKey() idempotencyKey: string | undefined,
    @Body() body: OpenDisputeBody,
    @Res({ passthrough: true }) res: Response,
  ) {
    this.authz.requireCustomer(claims);
    requireIdempotencyKey(idempotencyKey);
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const eventId = scopedEventId(accountId, 'open-dispute', idempotencyKey)!;
    const cardId = requireCardId(body?.card_id);
    const clearId = requireClearId(body?.clear_id);
    const response = await this.ledgerClient.openDispute(eventId, accountId, cardId, clearId);
    return respondWithOutcome(res, mapDisputeOutcome(response));
  }

  @Post(':disputeId/review')
  async startReview(
    @CurrentClaims() claims: Claims,
    @Param('disputeId') disputeId: string,
    @Query('account_id') queryAccountId: string | undefined,
    @IdempotencyKey() idempotencyKey: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ) {
    this.authz.requireOps(claims);
    requireIdempotencyKey(idempotencyKey);
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const eventId = scopedEventId(accountId, 'start-dispute-review', idempotencyKey)!;
    const response = await this.ledgerClient.startDisputeReview(eventId, accountId, disputeId);
    return respondWithOutcome(res, mapDisputeOutcome(response));
  }

  @Post(':disputeId/accept')
  async accept(
    @CurrentClaims() claims: Claims,
    @Param('disputeId') disputeId: string,
    @Query('account_id') queryAccountId: string | undefined,
    @IdempotencyKey() idempotencyKey: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ) {
    this.authz.requireOps(claims);
    requireIdempotencyKey(idempotencyKey);
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const eventId = scopedEventId(accountId, 'accept-dispute', idempotencyKey)!;
    const response = await this.ledgerClient.acceptDispute(eventId, accountId, disputeId);
    return respondWithOutcome(res, mapDisputeOutcome(response));
  }

  @Post(':disputeId/reject')
  async reject(
    @CurrentClaims() claims: Claims,
    @Param('disputeId') disputeId: string,
    @Query('account_id') queryAccountId: string | undefined,
    @IdempotencyKey() idempotencyKey: string | undefined,
    @Res({ passthrough: true }) res: Response,
  ) {
    this.authz.requireOps(claims);
    requireIdempotencyKey(idempotencyKey);
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const eventId = scopedEventId(accountId, 'reject-dispute', idempotencyKey)!;
    const response = await this.ledgerClient.rejectDispute(eventId, accountId, disputeId);
    return respondWithOutcome(res, mapDisputeOutcome(response));
  }
}
