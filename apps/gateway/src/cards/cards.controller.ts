import { Controller, Get, Param, Query } from '@nestjs/common';
import { Claims } from '../auth/claims';
import { CurrentClaims } from '../auth/current-claims.decorator';
import { AuthzService } from '../authz/authz.service';
import { LedgerClientService } from '../ledger-client/ledger-client.service';
import { grpcRepeated } from '../common/grpc-repeated';
import { mapCard } from '../ledger-client/response-mappers';

@Controller('v1/cards')
export class CardsController {
  constructor(
    private readonly authz: AuthzService,
    private readonly ledgerClient: LedgerClientService,
  ) {}

  @Get()
  async listCards(@CurrentClaims() claims: Claims, @Query('account_id') queryAccountId?: string) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.listCards(accountId);
    return { cards: grpcRepeated(response.cards).map(mapCard) };
  }

  @Get(':cardId')
  async getCard(
    @CurrentClaims() claims: Claims,
    @Param('cardId') cardId: string,
    @Query('account_id') queryAccountId?: string,
  ) {
    const accountId = this.authz.resolveAccountId(claims, queryAccountId);
    const response = await this.ledgerClient.getCard(accountId, cardId);
    return mapCard(response.card!);
  }
}
