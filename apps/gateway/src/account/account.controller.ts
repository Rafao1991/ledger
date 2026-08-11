import { Controller, Get, Query } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { mapAccount } from '../ledger-client/response-mappers';

@Controller('v1/account')
export class AccountController {
  constructor(
    private readonly authz: AuthzService,
    private readonly ledgerClient: LedgerClientService,
  ) {}

  @Get()
  async getAccount(@CurrentClaims() claims: Claims, @Query('account_id') queryAccountId?: string) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.getAccount(accountId);
    return mapAccount(response);
  }
}
