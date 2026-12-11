import { createClient, type Client } from '@libsql/client';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

export function createTursoClient(options?: {
  url?: string;
  authToken?: string;
}): Client {
  const url = options?.url ?? process.env.TURSO_DATABASE_URL;
  const authToken = options?.authToken ?? process.env.TURSO_AUTH_TOKEN;

  if (!url || url.trim().length === 0) {
    throw new Error(
      'TURSO_DATABASE_URL is not configured. Copy .env.example to .env and provide your Turso URL and token.',
    );
  }

  return createClient({
    url: url.trim(),
    authToken: authToken && authToken.trim().length > 0 ? authToken.trim() : undefined,
  });
}

export async function runMigrations(db: Client): Promise<void> {
  const migrationPath = path.resolve(
    __dirname,
    '../migrations/001_initial_schema.sql',
  );
  const sql = fs.readFileSync(migrationPath, 'utf-8');
  const withoutComments = sql.replace(/--.*$/gm, '');
  const statements = withoutComments
    .split(';')
    .map((s) => s.trim())
    .filter((s) => s.length > 0);

  for (const stmt of statements) {
    await db.execute(stmt);
  }
}
