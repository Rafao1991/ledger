import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { HttpExceptionFilter } from './common/http-exception.filter';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule);
  app.useGlobalFilters(new HttpExceptionFilter());
  const port = process.env.GATEWAY_PORT ? Number.parseInt(process.env.GATEWAY_PORT, 10) : 8080;
  await app.listen(port, '0.0.0.0');
  // eslint-disable-next-line no-console
  console.log(`Ledger Gateway on http://0.0.0.0:${port} (public read API /v1/*)`);
  // eslint-disable-next-line no-console
  console.log(`Ledger Core gRPC URL: ${process.env.LEDGER_CORE_GRPC_URL ?? 'localhost:50052'}`);
}

bootstrap();
