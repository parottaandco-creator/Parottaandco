import 'dotenv/config';
import bcrypt from 'bcryptjs';
import { createTursoClient, runMigrations } from '../db.js';

/**
 * One-time administrative command to initialize or update the single authorized
 * company login account. Reads ADMIN_EMAIL and ADMIN_PASSWORD from environment.
 */
async function main() {
  const email = (process.env.ADMIN_EMAIL ?? '').trim().toLowerCase();
  const password = process.env.ADMIN_PASSWORD ?? '';
  if (!email || !email.includes('@')) {
    throw new Error('Set ADMIN_EMAIL to a valid company email address.');
  }
  if (password.length < 8) {
    throw new Error('Set ADMIN_PASSWORD to at least 8 characters.');
  }

  const db = createTursoClient();
  await runMigrations(db);
  const hash = await bcrypt.hash(password, 12);
  const now = new Date().toISOString();

  await db.execute({
    sql: `INSERT INTO company_account (id, email, password_hash, display_name, created_at, updated_at)
          VALUES (1, ?, ?, 'PAROTA & CO.', ?, ?)
          ON CONFLICT(id) DO UPDATE SET
            email = excluded.email,
            password_hash = excluded.password_hash,
            updated_at = excluded.updated_at`,
    args: [email, hash, now, now],
  });

  console.log(`Initialized single authorized company account: ${email}`);
}

main().catch((err) => {
  console.error('init-account error:', err);
  process.exit(1);
});
