import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';
import { join } from 'path';
import { LEDGER_CORE_CLIENT } from './ledger-client.constants';
import { LedgerClientService } from './ledger-client.service';

@Module({
  imports: [
    ClientsModule.registerAsync([
      {
        name: LEDGER_CORE_CLIENT,
        useFactory: () => ({
          transport: Transport.GRPC,
          options: {
            package: 'ledger.v1',
            protoPath: join(__dirname, '..', '..', '..', '..', 'proto', 'ledger', 'v1', 'core.proto'),
            url: process.env.LEDGER_CORE_GRPC_URL ?? 'localhost:50052',
          },
        }),
      },
    ]),
  ],
  providers: [LedgerClientService],
  exports: [LedgerClientService],
})
export class LedgerClientModule {}
