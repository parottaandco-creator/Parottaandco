import 'dotenv/config';
import { createTursoClient, runMigrations } from '../db.js';

async function main() {
  const db = createTursoClient();
  await runMigrations(db);
  console.log('SQL migrations applied successfully.');
}

main().catch((err) => {
  console.error('Migration error:', err);
  process.exit(1);
});
