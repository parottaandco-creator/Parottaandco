import 'dotenv/config';

import { createTursoClient, runMigrations } from './db.js';
import { createPosServer } from './server.js';

async function main() {
  const jwtSecret = process.env.JWT_SECRET;
  if (!jwtSecret || jwtSecret.length < 16) {
    throw new Error('JWT_SECRET must be set in .env (at least 16 characters).');
  }
  const port = Number(process.env.PORT ?? 4000);
  const db = createTursoClient();
  await runMigrations(db);

  const server = createPosServer({
    db,
    jwtSecret,
    jwtExpiresIn: process.env.JWT_EXPIRES_IN ?? '30d',
    corsOrigin: process.env.CORS_ORIGIN ?? '*',
  });

  server.httpServer.listen(port, '0.0.0.0', () => {
    console.log(
      `PAROTA & CO. POS Turso Backend listening on http://0.0.0.0:${port}`,
    );
  });
}

main().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
