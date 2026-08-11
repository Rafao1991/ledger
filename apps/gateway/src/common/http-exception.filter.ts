import { ArgumentsHost, Catch, ExceptionFilter, HttpException, HttpStatus } from '@nestjs/common';
import type { Response } from 'express';

@Catch()
export class HttpExceptionFilter implements ExceptionFilter {
  catch(exception: unknown, host: ArgumentsHost): void {
    const response = host.switchToHttp().getResponse<Response>();
    const [status, message] = this.resolve(exception);
    response.status(status).json({ error: message });
  }

  private resolve(exception: unknown): [number, string] {
    if (exception instanceof HttpException) {
      const body = exception.getResponse();
      const rawMessage =
        typeof body === 'string' ? body : (body as { message?: string | string[] }).message ?? exception.message;
      const message = Array.isArray(rawMessage) ? rawMessage.join(', ') : rawMessage;
      return [exception.getStatus(), message];
    }
    const message = exception instanceof Error ? exception.message : 'internal error';
    return [HttpStatus.INTERNAL_SERVER_ERROR, message];
  }
}
