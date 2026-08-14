import { Body, Controller, Post, Query, Res } from '@nestjs/common';
import type { Response } from 'express';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { AuthzService } from '../authz/authz.service';
import { IdempotencyKey } from '../common/idempotency-key.decorator';
import { requireIdempotencyKey } from '../common/idempotency';
import { respondWithOutcome } from '../common/respond-with-outcome';
import { requireCardId, requirePositiveAmount } from '../common/write-body';
import { LedgerClientService, scopedEventId } from '../ledger-client/ledger-client.service';
import { mapPaymentOutcome } from '../ledger-client/response-mappers';

interface RecordPaymentBody {
  card_id: string;
  amount: number;
}

@Controller('v1/payments')
export class PaymentsController {
  constructor(
    private readonly authz: AuthzService,
    private readonly ledgerClient: LedgerClientService,
  ) {}

  @Post()
  async recordPayment(
    @CurrentClaims() claims: Claims,
    @Query('account_id') queryAccountId: string | undefined,
    @IdempotencyKey() idempotencyKey: string | undefined,
    @Body() body: RecordPaymentBody,
    @Res({ passthrough: true }) res: Response,
  ) {
    this.authz.requireCustomer(claims);
    requireIdempotencyKey(idempotencyKey);
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const eventId = scopedEventId(accountId, 'record-payment', idempotencyKey)!;
    const cardId = requireCardId(body?.card_id);
    const amount = requirePositiveAmount(body?.amount);
    const response = await this.ledgerClient.recordPayment(eventId, accountId, cardId, amount);
    return respondWithOutcome(res, mapPaymentOutcome(response));
  }
}
