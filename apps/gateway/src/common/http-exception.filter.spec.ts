import { ArgumentsHost, BadRequestException, ForbiddenException, HttpException } from '@nestjs/common';
import { HttpExceptionFilter } from './http-exception.filter';

function hostWithResponse() {
  const response = { status: jest.fn().mockReturnThis(), json: jest.fn() };
  const host = { switchToHttp: () => ({ getResponse: () => response }) } as unknown as ArgumentsHost;
  return { host, response };
}

describe('HttpExceptionFilter', () => {
  const filter = new HttpExceptionFilter();

  it('maps a string-message HttpException to {error, status}', () => {
    const { host, response } = hostWithResponse();
    filter.catch(new ForbiddenException('ops role required'), host);
    expect(response.status).toHaveBeenCalledWith(403);
    expect(response.json).toHaveBeenCalledWith({ error: 'ops role required' });
  });

  it('maps a custom-status HttpException to {error, status}', () => {
    const { host, response } = hostWithResponse();
    filter.catch(new HttpException('rate limit exceeded', 429), host);
    expect(response.status).toHaveBeenCalledWith(429);
    expect(response.json).toHaveBeenCalledWith({ error: 'rate limit exceeded' });
  });

  it('maps BadRequestException to 400', () => {
    const { host, response } = hostWithResponse();
    filter.catch(new BadRequestException('missing Idempotency-Key header'), host);
    expect(response.status).toHaveBeenCalledWith(400);
    expect(response.json).toHaveBeenCalledWith({ error: 'missing Idempotency-Key header' });
  });

  it('maps an unknown Error to 500', () => {
    const { host, response } = hostWithResponse();
    filter.catch(new Error('boom'), host);
    expect(response.status).toHaveBeenCalledWith(500);
    expect(response.json).toHaveBeenCalledWith({ error: 'internal error' });
  });
});
