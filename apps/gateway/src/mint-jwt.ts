import { JwtService } from '@nestjs/jwt';

interface MintArgs {
  sub: string;
  accountId: string;
  roles: string[];
}

function flag(argv: string[], name: string, fallback: string): string {
  const idx = argv.indexOf(name);
  return idx >= 0 && argv[idx + 1] !== undefined ? argv[idx + 1] : fallback;
}

function parseArgs(argv: string[]): MintArgs {
  const rolesRaw = flag(argv, '--roles', process.env.JWT_ROLES ?? 'customer');
  return {
    sub: flag(argv, '--sub', process.env.JWT_SUB ?? 'c1'),
    accountId: flag(argv, '--account-id', process.env.JWT_ACCOUNT_ID ?? 'a1'),
    roles: rolesRaw
      .split(',')
      .map((role) => role.trim())
      .filter((role) => role.length > 0),
  };
}

export function mintToken(args: MintArgs, secret = process.env.GATEWAY_JWT_SECRET): string {
  if (!secret) {
    throw new Error('GATEWAY_JWT_SECRET not set');
  }
  const jwtService = new JwtService();
  return jwtService.sign(
    { sub: args.sub, account_id: args.accountId, roles: args.roles },
    { secret, algorithm: 'HS256', expiresIn: '24h' },
  );
}

function main(): void {
  const args = parseArgs(process.argv.slice(2));
  // eslint-disable-next-line no-console
  console.log(mintToken(args));
}

if (require.main === module) {
  main();
}
