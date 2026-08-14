import { Controller, Get, Param, Query } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { grpcRepeated } from '../common/grpc-repeated';
import { parseOptionalNonNegInt } from '../common/parse-int';
import { mapTransaction } from '../ledger-client/response-mappers';

@Controller('v1/transactions')
export class TransactionsController {
  constructor(
    private readonly authz: AuthzService,
    private readonly ledgerClient: LedgerClientService,
  ) {}

  @Get()
  async listTransactions(
    @CurrentClaims() claims: Claims,
    @Query('account_id') queryAccountId?: string,
    @Query('card_id') cardId?: string,
    @Query('status') status?: string,
    @Query('limit') limit?: string,
    @Query('offset') offset?: string,
  ) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.listTransactions(accountId, {
      cardId,
      status,
      limit: parseOptionalNonNegInt(limit, 'limit'),
      offset: parseOptionalNonNegInt(offset, 'offset'),
    });
    return { transactions: grpcRepeated(response.transactions).map(mapTransaction) };
  }

  @Get(':authId')
  async getTransaction(
    @CurrentClaims() claims: Claims,
    @Param('authId') authId: string,
    @Query('account_id') queryAccountId?: string,
  ) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.getTransaction(accountId, authId);
    return mapTransaction(response.transaction!);
  }
}
