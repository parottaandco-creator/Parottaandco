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

export async function configureDbPragmas(db: Client): Promise<void> {
  try {
    await Promise.all([
      db.execute('PRAGMA journal_mode = WAL'),
      db.execute('PRAGMA synchronous = NORMAL'),
      db.execute('PRAGMA busy_timeout = 5000'),
    ]);
  } catch {
    // Remote Turso HTTP connections manage WAL/concurrency server-side.
  }
}

export async function getAppliedMigrations(db: Client): Promise<string[]> {
  try {
    const res = await db.execute(
      'SELECT id FROM schema_migrations ORDER BY id ASC',
    );
    return res.rows.map((r) => String(r.id));
  } catch {
    return [];
  }
}

const EXPECTED_001_TABLES = [
  'business_settings',
  'company_account',
  'categories',
  'products',
  'restaurant_tables',
  'customers',
  'orders',
  'bills',
  'payments',
  'refunds',
  'audit_logs',
];

export async function runMigrations(db: Client): Promise<void> {
  await configureDbPragmas(db);
  await db.execute(
    `CREATE TABLE IF NOT EXISTS schema_migrations (
       id TEXT PRIMARY KEY,
       applied_at TEXT NOT NULL
     )`,
  );

  const migrationsDir = path.resolve(__dirname, '../migrations');
  const files = fs
    .readdirSync(migrationsDir)
    .filter((f) => f.endsWith('.sql'))
    .sort();

  const appliedRes = await db.execute('SELECT id FROM schema_migrations');
  const appliedSet = new Set(appliedRes.rows.map((r) => String(r.id)));

  const pendingFiles = files.filter((f) => !appliedSet.has(f));
  if (pendingFiles.length === 0) return;

  let existingTables: Set<string> | null = null;
  if (!appliedSet.has('001_initial_schema.sql')) {
    const existingTablesRes = await db.execute(
      "SELECT name FROM sqlite_master WHERE type = 'table'",
    );
    existingTables = new Set(
      existingTablesRes.rows.map((r) => String(r.name)),
    );
  }

  for (const file of pendingFiles) {
    // Safe adoption check for pre-tracker 001_initial_schema.sql
    if (file === '001_initial_schema.sql' && existingTables) {
      const present = EXPECTED_001_TABLES.filter((t) => existingTables!.has(t));
      if (present.length === EXPECTED_001_TABLES.length) {
        await db.execute({
          sql: 'INSERT INTO schema_migrations (id, applied_at) VALUES (?, ?)',
          args: [file, new Date().toISOString()],
        });
        continue;
      }
      if (present.length > 0) {
        const missing = EXPECTED_001_TABLES.filter(
          (t) => !existingTables!.has(t),
        );
        throw new Error(
          `Ambiguous migration state for 001_initial_schema.sql: found [${present.join(', ')}] but missing [${missing.join(', ')}].`,
        );
      }
    }

    const sql = fs.readFileSync(path.join(migrationsDir, file), 'utf-8');
    const withoutComments = sql.replace(/--.*$/gm, '');
    const statements = withoutComments
      .split(';')
      .map((s) => s.trim())
      .filter((s) => s.length > 0);

    const tx = await db.transaction('write');
    try {
      for (const stmt of statements) {
        await tx.execute(stmt);
      }
      await tx.execute({
        sql: 'INSERT INTO schema_migrations (id, applied_at) VALUES (?, ?)',
        args: [file, new Date().toISOString()],
      });
      await tx.commit();
    } catch (err) {
      try {
        await tx.rollback();
      } catch {
        // ignore rollback error
      }
      throw err;
    }
  }
}
