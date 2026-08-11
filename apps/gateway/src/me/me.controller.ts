import { Controller, Get } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { mapCustomer } from '../ledger-client/response-mappers';

@Controller('v1/me')
export class MeController {
  constructor(private readonly ledgerClient: LedgerClientService) {}

  @Get()
  async getMe(@CurrentClaims() claims: Claims) {
    const response = await this.ledgerClient.getCustomer(claims.customerId);
    return mapCustomer(response);
  }
}
