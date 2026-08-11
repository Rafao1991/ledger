import { Controller, Get, Param, Query } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { mapDispute } from '../ledger-client/response-mappers';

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
    return { disputes: response.disputes.map(mapDispute) };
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
}
