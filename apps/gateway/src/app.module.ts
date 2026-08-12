import { Module } from '@nestjs/common';
import { APP_FILTER, APP_GUARD, APP_INTERCEPTOR } from '@nestjs/core';
import { JwtModule } from '@nestjs/jwt';
import { AccountController } from './account/account.controller';
import { JwtAuthGuard } from './auth/jwt-auth.guard';
import { AuthzService } from './authz/authz.service';
import { CardsController } from './cards/cards.controller';
import { HttpExceptionFilter } from './common/http-exception.filter';
import { NotFoundController } from './common/not-found.controller';
import { DisputesController } from './disputes/disputes.controller';
import { LedgerClientModule } from './ledger-client/ledger-client.module';
import { MeController } from './me/me.controller';
import { PaymentsController } from './payments/payments.controller';
import { RateLimitGuard } from './rate-limit/rate-limit.guard';
import { RateLimitService } from './rate-limit/rate-limit.service';
import { StatementsController } from './statements/statements.controller';
import { TransactionsController } from './transactions/transactions.controller';
import { TELEMETRY_RECORDER } from './telemetry/telemetry.tokens';
import { OtelRecorder } from './telemetry/otel-recorder';
import { TelemetryInterceptor } from './telemetry/telemetry.interceptor';

@Module({
  imports: [JwtModule.register({}), LedgerClientModule],
  controllers: [
    MeController,
    AccountController,
    CardsController,
    TransactionsController,
    StatementsController,
    DisputesController,
    PaymentsController,
    NotFoundController,
  ],
  providers: [
    AuthzService,
    RateLimitService,
    { provide: APP_FILTER, useClass: HttpExceptionFilter },
    { provide: APP_GUARD, useClass: JwtAuthGuard },
    { provide: APP_GUARD, useClass: RateLimitGuard },
    { provide: TELEMETRY_RECORDER, useClass: OtelRecorder },
    { provide: APP_INTERCEPTOR, useClass: TelemetryInterceptor },
  ],
})
export class AppModule {}
