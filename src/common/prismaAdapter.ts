import { PrismaPg } from '@prisma/adapter-pg';
import type { PoolConfig } from 'pg';

export type PostgresPoolOptions = Omit<PoolConfig, 'connectionString'>;

/**
 * Extracts the PostgreSQL schema selected by a Prisma-style connection URL.
 *
 * The `pg` driver does not apply Prisma's `schema` query parameter itself, so
 * Prisma 7 adapter callers pass this value explicitly when it is configured.
 *
 * @param connectionString PostgreSQL connection URL used to create an adapter.
 * @returns The selected schema, or `undefined` for an absent, empty, or malformed URL.
 * @throws This function never throws; malformed URLs defer to normal driver validation.
 */
export function getPostgresSchema(
  connectionString: string,
): string | undefined {
  try {
    return new URL(connectionString).searchParams.get('schema') || undefined;
  } catch {
    return undefined;
  }
}

/**
 * Creates a Prisma 7 PostgreSQL driver adapter from an existing service URL.
 *
 * Member and engagements clients use this helper so the current environment
 * variable contract and Prisma-style `?schema=` behavior remain unchanged.
 *
 * @param connectionString PostgreSQL URL supplied by the existing environment.
 * @param environmentVariable Name reported when the required URL is absent.
 * @param poolOptions Optional `pg` pool settings applied without replacing the URL.
 * @returns A configured PostgreSQL adapter for Prisma Client.
 * @throws Error when the connection URL is not configured.
 */
export function createPostgresAdapter(
  connectionString: string | undefined,
  environmentVariable: string,
  poolOptions: PostgresPoolOptions = {},
): PrismaPg {
  if (!connectionString) {
    throw new Error(`${environmentVariable} is not configured`);
  }

  const schema = getPostgresSchema(connectionString);
  // pg starts each pooled connection with these options, including transaction connections.
  if (schema) {
    const url = new URL(connectionString);
    const options = url.searchParams.get('options') || poolOptions.options || process.env.PGOPTIONS || '';
    // Quote one SQL identifier, then escape whitespace and backslashes for PostgreSQL's option parser.
    const identifier = '"' + schema.replace(/"/g, '""') + '"';
    const searchPath = identifier.replace(/[\\\s]/g, '\\$&');
    url.searchParams.set('options', [options, '-c search_path=' + searchPath].filter(Boolean).join(' '));
    connectionString = url.toString();
  }
  return new PrismaPg(
    { ...poolOptions, connectionString },
    schema ? { schema } : undefined,
  );
}
