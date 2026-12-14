import bcrypt from 'bcryptjs';
import cors from 'cors';
import express, { type NextFunction, type Request, type Response } from 'express';
import helmet from 'helmet';
import http from 'node:http';
import jwt from 'jsonwebtoken';
import { WebSocketServer, WebSocket } from 'ws';
import type { Client } from '@libsql/client';

import {
  commitSnapshotTransactional,
  getMutationStatus,
  migrateOnceIfEmpty,
  readFullSnapshot,
  type PosSnapshotPayload,
} from './sync-store.js';

export interface AuthTokenPayload {
  sub: string;
  email: string;
  businessId: string;
}

export interface PosBackendServer {
  app: express.Express;
  httpServer: http.Server;
  wss: WebSocketServer;
  broadcastRevision: (revision: number, actorDeviceId?: string) => void;
  close: () => Promise<void>;
}

export function createPosServer(options: {
  db: Client;
  jwtSecret: string;
  jwtExpiresIn?: string;
  corsOrigin?: string;
}): PosBackendServer {
  const { db, jwtSecret, jwtExpiresIn = '30d', corsOrigin = '*' } = options;
  const app = express();

  app.use(helmet());
  app.use(cors({ origin: corsOrigin }));
  app.use(express.json({ limit: '5mb' }));

  const httpServer = http.createServer(app);
  const wss = new WebSocketServer({ server: httpServer, path: '/ws' });

  const clients = new Map<WebSocket, { deviceId: string; email: string }>();

  function verifyJwt(token: string): AuthTokenPayload | null {
    try {
      return jwt.verify(token, jwtSecret) as AuthTokenPayload;
    } catch {
      return null;
    }
  }

  function requireAuth(req: Request, res: Response, next: NextFunction): void {
    const header = req.headers.authorization;
    if (!header || !header.startsWith('Bearer ')) {
      res.status(401).json({ error: 'Authentication required.' });
      return;
    }
    const payload = verifyJwt(header.slice(7).trim());
    if (!payload) {
      res.status(401).json({ error: 'Invalid or expired session token.' });
      return;
    }
    (req as Request & { authUser?: AuthTokenPayload }).authUser = payload;
    next();
  }

  function broadcastRevision(revision: number, actorDeviceId?: string): void {
    const msg = JSON.stringify({
      type: 'SNAPSHOT_UPDATED',
      revision,
      actorDeviceId: actorDeviceId ?? null,
      timestamp: new Date().toISOString(),
    });
    for (const [ws] of clients.entries()) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(msg);
      }
    }
  }

  wss.on('connection', async (ws, req) => {
    const url = new URL(req.url ?? '/ws', 'http://localhost');
    const token = url.searchParams.get('token') ?? '';
    const deviceId = url.searchParams.get('deviceId') ?? 'unknown';
    const lastRevision = Number(url.searchParams.get('lastRevision') ?? -1);

    const payload = verifyJwt(token);
    if (!payload) {
      ws.close(4001, 'Unauthorized');
      return;
    }

    clients.set(ws, { deviceId, email: payload.email });
    ws.send(
      JSON.stringify({
        type: 'CONNECTED',
        email: payload.email,
        deviceId,
        timestamp: new Date().toISOString(),
      }),
    );

    // Missed-event recovery on reconnect
    if (lastRevision >= 0) {
      try {
        const meta = await db.execute(
          'SELECT revision FROM business_settings WHERE id = 1',
        );
        const serverRev =
          meta.rows.length > 0 ? Number(meta.rows[0].revision ?? 0) : 0;
        if (serverRev > lastRevision && ws.readyState === WebSocket.OPEN) {
          ws.send(
            JSON.stringify({
              type: 'SYNC_REQUIRED',
              revision: serverRev,
              timestamp: new Date().toISOString(),
            }),
          );
        }
      } catch {
        // ignore transient read error on initial connect
      }
    }

    ws.on('close', () => {
      clients.delete(ws);
    });
  });

  // Health check
  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'parota-co-pos-backend' });
  });

  // Single authorized company login (NO registration / signup endpoint)
  app.post('/api/auth/login', async (req, res) => {
    const email = String(req.body?.email ?? '').trim().toLowerCase();
    const password = String(req.body?.password ?? '');
    if (!email || !password) {
      res.status(400).json({ error: 'Company email and password are required.' });
      return;
    }

    try {
      const accRes = await db.execute({
        sql: 'SELECT id, email, password_hash, display_name FROM company_account WHERE id = 1',
        args: [],
      });
      if (accRes.rows.length === 0) {
        res.status(503).json({
          error:
            'Company account has not been initialized. Run `npm run init-account` on the server.',
        });
        return;
      }
      const row = accRes.rows[0];
      const storedEmail = String(row.email).trim().toLowerCase();
      const storedHash = String(row.password_hash);
      const ok = email === storedEmail && (await bcrypt.compare(password, storedHash));
      if (!ok) {
        res.status(401).json({ error: 'Invalid company email or password.' });
        return;
      }

      const token = jwt.sign(
        {
          sub: 'company-1',
          email: storedEmail,
          businessId: 'parota_co_main',
        } satisfies AuthTokenPayload,
        jwtSecret,
        { expiresIn: jwtExpiresIn as jwt.SignOptions['expiresIn'] },
      );

      res.json({
        token,
        user: {
          uid: 'company-1',
          email: storedEmail,
          displayName: String(row.display_name ?? 'PAROTA & CO.'),
        },
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Login failed.',
      });
    }
  });

  app.get('/api/auth/me', requireAuth, (req, res) => {
    const user = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    res.json({ user });
  });

  // Fetch full shared cloud snapshot
  app.get('/api/sync/snapshot', requireAuth, async (_req, res) => {
    try {
      const snapshot = await readFullSnapshot(db);
      res.json({ snapshot });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Failed to load snapshot.',
      });
    }
  });

  // Controlled one-time migration from SharedPreferences JSON
  app.post('/api/sync/migrate', requireAuth, async (req, res) => {
    const localSnapshot = req.body?.snapshot as PosSnapshotPayload | undefined;
    if (!localSnapshot) {
      res.status(400).json({ error: 'Missing snapshot payload.' });
      return;
    }
    try {
      const result = await migrateOnceIfEmpty(db, localSnapshot);
      if (result.migrated) {
        broadcastRevision(result.snapshot.revision, req.body?.deviceId);
      }
      res.json(result);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Migration failed.',
      });
    }
  });

  // Check whether a clientMutationId was already committed (used for timeout recovery)
  app.get('/api/sync/mutation-status/:clientMutationId', requireAuth, async (req, res) => {
    const clientMutationId = String(req.params.clientMutationId ?? '').trim();
    if (!clientMutationId) {
      res.status(400).json({ error: 'Missing clientMutationId.' });
      return;
    }
    const authUser = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    const businessId = authUser?.businessId ?? 'parota_co_main';
    try {
      const status = await getMutationStatus(db, clientMutationId, businessId);
      res.json(status);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Failed to check mutation status.',
      });
    }
  });

  // Transactional commit with optimistic revision & stock conflict validation
  app.post('/api/sync/commit', requireAuth, async (req, res) => {
    const nextSnapshot = req.body?.snapshot as PosSnapshotPayload | undefined;
    const expectedBaseRevision = Number(req.body?.expectedBaseRevision ?? 0);
    const stockDeltas = (req.body?.stockDeltas ?? {}) as Record<string, number>;
    const deviceId = req.body?.deviceId ? String(req.body.deviceId) : undefined;
    const clientMutationId = req.body?.clientMutationId
      ? String(req.body.clientMutationId).trim()
      : undefined;
    const mutationType = req.body?.mutationType
      ? String(req.body.mutationType).trim()
      : undefined;
    const authUser = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    const businessId = authUser?.businessId ?? 'parota_co_main';

    if (!nextSnapshot) {
      res.status(400).json({ error: 'Missing snapshot payload.' });
      return;
    }

    const result = await commitSnapshotTransactional(
      db,
      nextSnapshot,
      expectedBaseRevision,
      stockDeltas,
      { clientMutationId, deviceId, businessId, mutationType },
    );

    if (!result.ok) {
      res.status(result.conflict ? 409 : 500).json(result);
      return;
    }

    // Broadcast ONLY after a fresh Turso/SQLite transaction commits (skip duplicate acks)
    if (!result.deduplicated) {
      broadcastRevision(result.revision, deviceId);
    }
    res.json(result);
  });

  return {
    app,
    httpServer,
    wss,
    broadcastRevision,
    close: () =>
      new Promise<void>((resolve) => {
        for (const ws of clients.keys()) {
          ws.close();
        }
        wss.close(() => {
          httpServer.close(() => resolve());
        });
      }),
  };
}
