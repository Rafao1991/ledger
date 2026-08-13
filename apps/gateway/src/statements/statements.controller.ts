import { Controller, Get, Param, Query } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { grpcRepeated } from '../common/grpc-repeated';
import { mapStatement } from '../ledger-client/response-mappers';

@Controller('v1/statements')
export class StatementsController {
  constructor(
    private readonly authz: AuthzService,
    private readonly ledgerClient: LedgerClientService,
  ) {}

  @Get()
  async listStatements(@CurrentClaims() claims: Claims, @Query('account_id') queryAccountId?: string) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.listStatements(accountId);
    return { statements: grpcRepeated(response.statements).map(mapStatement) };
  }

  @Get(':statementId')
  async getStatement(
    @CurrentClaims() claims: Claims,
    @Param('statementId') statementId: string,
    @Query('account_id') queryAccountId?: string,
  ) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.getStatement(accountId, statementId);
    return mapStatement(response.statement!);
  }
}
