import bcrypt from 'bcryptjs';
import cors from 'cors';
import express, { type NextFunction, type Request, type Response } from 'express';
import helmet from 'helmet';
import http from 'node:http';
import zlib from 'node:zlib';
import jwt from 'jsonwebtoken';
import { WebSocketServer, WebSocket } from 'ws';
import type { Client } from '@libsql/client';

import { ServerMetrics } from './metrics.js';
import { SlidingRateLimiter } from './rate-limit.js';
import {
  commitEntityBillingTransactional,
  commitSnapshotTransactional,
  getMutationStatus,
  getTenantRevision,
  migrateOnceIfEmpty,
  readBillsPaginated,
  readFullSnapshotAndCache,
  type EntityCommitPayload,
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
  metrics: ServerMetrics;
  broadcastRevision: (
    revision: number,
    actorDeviceId?: string,
    businessId?: string,
  ) => void;
  close: () => Promise<void>;
}

export function createPosServer(options: {
  db: Client;
  jwtSecret: string;
  jwtExpiresIn?: string;
  corsOrigin?: string;
  rateLimitPerDevicePerMin?: number;
}): PosBackendServer {
  const {
    db,
    jwtSecret,
    jwtExpiresIn = '30d',
    corsOrigin = '*',
    rateLimitPerDevicePerMin = 600,
  } = options;
  const app = express();
  const metrics = new ServerMetrics();

  app.use(helmet());
  app.use(cors({ origin: corsOrigin }));
  app.use(express.json({ limit: '5mb' }));

  // Lightweight gzip compression for JSON payloads >= 1 KB
  app.use((req, res, next) => {
    const accept = String(req.headers['accept-encoding'] ?? '');
    if (!accept.includes('gzip')) {
      next();
      return;
    }
    const origJson = res.json.bind(res);
    res.json = ((body: unknown) => {
      const jsonStr = JSON.stringify(body);
      if (Buffer.byteLength(jsonStr) < 1024) {
        return origJson(body);
      }
      zlib.gzip(jsonStr, (err, compressed) => {
        if (err || res.headersSent) {
          if (!res.headersSent) origJson(body);
          return;
        }
        res.setHeader('Content-Type', 'application/json; charset=utf-8');
        res.setHeader('Content-Encoding', 'gzip');
        res.setHeader('Vary', 'Accept-Encoding');
        res.end(compressed);
      });
      return res;
    }) as Response['json'];
    next();
  });

  app.use((req, res, next) => {
    const start = process.hrtime.bigint();
    res.on('finish', () => {
      const elapsedMs = Number(process.hrtime.bigint() - start) / 1_000_000;
      metrics.recordRequest(elapsedMs, res.statusCode);
    });
    next();
  });

  const loginLimiter = new SlidingRateLimiter(60_000, 60);
  const apiLimiter = new SlidingRateLimiter(60_000, rateLimitPerDevicePerMin);

  const httpServer = http.createServer(app);
  httpServer.keepAliveTimeout = 65_000;
  httpServer.headersTimeout = 66_000;
  httpServer.requestTimeout = 30_000;

  const wss = new WebSocketServer({ server: httpServer, path: '/ws' });

  const clients = new Map<
    WebSocket,
    { deviceId: string; email: string; businessId: string; isAlive: boolean }
  >();
  const businessRooms = new Map<string, Set<WebSocket>>();
  const pendingBroadcasts = new Map<
    string,
    {
      revision: number;
      actorDeviceId?: string;
      timer: NodeJS.Timeout;
    }
  >();

  // Keep WebSockets alive through Render proxy (~60s idle timeout) and prune dead sockets
  const heartbeatTimer = setInterval(() => {
    for (const [ws, info] of clients.entries()) {
      if (!info.isAlive) {
        clients.delete(ws);
        const r = businessRooms.get(info.businessId);
        if (r) {
          r.delete(ws);
          if (r.size === 0) businessRooms.delete(info.businessId);
        }
        ws.terminate();
        continue;
      }
      info.isAlive = false;
      if (ws.readyState === WebSocket.OPEN) {
        ws.ping();
      }
    }
  }, 25_000);
  heartbeatTimer.unref();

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

  const deviceRateLimit = apiLimiter.middleware((req) => {
    const authUser = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    const deviceId =
      String(req.headers['x-device-id'] ?? req.body?.deviceId ?? req.ip ?? 'anon');
    return `${authUser?.businessId ?? 'anon'}:${deviceId}`;
  });

  function flushBroadcast(businessId: string): void {
    const pending = pendingBroadcasts.get(businessId);
    if (!pending) return;
    pendingBroadcasts.delete(businessId);
    const room = businessRooms.get(businessId);
    if (!room || room.size === 0) return;

    const msg = JSON.stringify({
      type: 'SNAPSHOT_UPDATED',
      revision: pending.revision,
      businessId,
      actorDeviceId: pending.actorDeviceId ?? null,
      timestamp: new Date().toISOString(),
    });
    for (const ws of room) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(msg);
      }
    }
  }

  function broadcastRevision(
    revision: number,
    actorDeviceId?: string,
    businessId = 'parota_co_main',
  ): void {
    const existing = pendingBroadcasts.get(businessId);
    if (existing) {
      if (revision >= existing.revision) {
        existing.revision = revision;
        existing.actorDeviceId = actorDeviceId;
      }
      return;
    }
    const timer = setTimeout(() => flushBroadcast(businessId), 15);
    pendingBroadcasts.set(businessId, { revision, actorDeviceId, timer });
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

    const businessId = payload.businessId || 'parota_co_main';
    clients.set(ws, { deviceId, email: payload.email, businessId, isAlive: true });
    ws.on('pong', () => {
      const entry = clients.get(ws);
      if (entry) entry.isAlive = true;
    });
    let room = businessRooms.get(businessId);
    if (!room) {
      room = new Set<WebSocket>();
      businessRooms.set(businessId, room);
    }
    room.add(ws);

    ws.send(
      JSON.stringify({
        type: 'CONNECTED',
        email: payload.email,
        businessId,
        deviceId,
        timestamp: new Date().toISOString(),
      }),
    );

    // Missed-event recovery on reconnect scoped to businessId
    if (lastRevision >= 0) {
      try {
        const serverRev = await getTenantRevision(db, businessId);
        if (serverRev > lastRevision && ws.readyState === WebSocket.OPEN) {
          ws.send(
            JSON.stringify({
              type: 'SYNC_REQUIRED',
              revision: serverRev,
              businessId,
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
      const r = businessRooms.get(businessId);
      if (r) {
        r.delete(ws);
        if (r.size === 0) {
          businessRooms.delete(businessId);
        }
      }
    });
  });

  // Health & diagnostics endpoints
  app.get('/health', (_req, res) => {
    res.json({
      status: 'ok',
      service: 'parota-co-pos-backend',
      activeWebSockets: clients.size,
      businessesConnected: businessRooms.size,
    });
  });

  app.get('/api/health/metrics', requireAuth, (_req, res) => {
    res.json({
      status: 'ok',
      metrics: metrics.snapshot(clients.size, businessRooms.size),
    });
  });

  // Company / business login (supports multi-business accounts + legacy company_account fallback)
  app.post(
    '/api/auth/login',
    loginLimiter.middleware((req) => {
      const dev = String(
        req.headers['x-device-id'] ?? req.body?.deviceId ?? 'shared',
      );
      return `${req.ip || 'unknown'}:${dev}`;
    }),
    async (req, res) => {
      const email = String(req.body?.email ?? '').trim().toLowerCase();
      const password = String(req.body?.password ?? '');
      if (!email || !password) {
        res
          .status(400)
          .json({ error: 'Company email and password are required.' });
        return;
      }

      try {
        let accountId = 'company-1';
        let businessId = 'parota_co_main';
        let storedEmail = '';
        let storedHash = '';
        let displayName = 'PAROTA & CO.';
        let found = false;

        try {
          const multiRes = await db.execute({
            sql: 'SELECT id, business_id, email, password_hash, display_name FROM business_accounts WHERE LOWER(email) = ? LIMIT 1',
            args: [email],
          });
          if (multiRes.rows.length > 0) {
            const row = multiRes.rows[0];
            accountId = String(row.id);
            businessId = String(row.business_id || 'parota_co_main');
            storedEmail = String(row.email).trim().toLowerCase();
            storedHash = String(row.password_hash);
            displayName = String(row.display_name ?? 'PAROTA & CO.');
            found = true;
          }
        } catch {
          // business_accounts may not exist prior to migration 003
        }

        if (!found) {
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
          storedEmail = String(row.email).trim().toLowerCase();
          storedHash = String(row.password_hash);
          displayName = String(row.display_name ?? 'PAROTA & CO.');
          found = email === storedEmail;
        }

        const ok = found && (await bcrypt.compare(password, storedHash));
        if (!ok) {
          res.status(401).json({ error: 'Invalid company email or password.' });
          return;
        }

        const token = jwt.sign(
          {
            sub: accountId,
            email: storedEmail,
            businessId,
          } satisfies AuthTokenPayload,
          jwtSecret,
          { expiresIn: jwtExpiresIn as jwt.SignOptions['expiresIn'] },
        );

        res.json({
          token,
          user: {
            uid: accountId,
            email: storedEmail,
            businessId,
            displayName,
          },
        });
      } catch (err) {
        res.status(500).json({
          error: err instanceof Error ? err.message : 'Login failed.',
        });
      }
    },
  );

  app.get('/api/auth/me', requireAuth, (req, res) => {
    const user = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    res.json({ user });
  });

  // Fetch full shared cloud snapshot (supports ?sinceRevision=N for 304 Not Modified)
  app.get('/api/sync/snapshot', requireAuth, deviceRateLimit, async (req, res) => {
    const authUser = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    const businessId = authUser?.businessId ?? 'parota_co_main';
    const sinceRevRaw = req.query.sinceRevision;
    try {
      if (sinceRevRaw !== undefined) {
        const sinceRev = Number(sinceRevRaw);
        if (Number.isFinite(sinceRev) && sinceRev >= 0) {
          const currentRev = await getTenantRevision(db, businessId);
          if (currentRev > 0 && currentRev <= sinceRev) {
            res.status(304).end();
            return;
          }
        }
      }
      const snapshot = await readFullSnapshotAndCache(db, businessId, {
        useCache: true,
        metrics,
      });
      res.json({ snapshot });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Failed to load snapshot.',
      });
    }
  });

  // Server-side paginated bills endpoint
  app.get('/api/sync/bills', requireAuth, deviceRateLimit, async (req, res) => {
    const authUser = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    const businessId = authUser?.businessId ?? 'parota_co_main';
    const page = Number(req.query.page ?? 1);
    const limit = Number(req.query.limit ?? 50);
    try {
      const result = await readBillsPaginated(db, businessId, page, limit);
      res.json(result);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Failed to load bills.',
      });
    }
  });

  // Controlled one-time migration from SharedPreferences JSON
  app.post('/api/sync/migrate', requireAuth, deviceRateLimit, async (req, res) => {
    const localSnapshot = req.body?.snapshot as PosSnapshotPayload | undefined;
    const authUser = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    const businessId = authUser?.businessId ?? 'parota_co_main';
    if (!localSnapshot) {
      res.status(400).json({ error: 'Missing snapshot payload.' });
      return;
    }
    try {
      const result = await migrateOnceIfEmpty(db, localSnapshot, businessId);
      if (result.migrated) {
        broadcastRevision(
          result.snapshot.revision,
          req.body?.deviceId,
          businessId,
        );
      }
      res.json(result);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Migration failed.',
      });
    }
  });

  // Check whether a clientMutationId was already committed (used for timeout recovery)
  app.get(
    '/api/sync/mutation-status/:clientMutationId',
    requireAuth,
    deviceRateLimit,
    async (req, res) => {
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
          error:
            err instanceof Error
              ? err.message
              : 'Failed to check mutation status.',
        });
      }
    },
  );

  // Transactional commit with optimistic revision & stock conflict validation
  app.post('/api/sync/commit', requireAuth, deviceRateLimit, async (req, res) => {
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
      { clientMutationId, deviceId, businessId, mutationType, metrics },
    );

    if (!result.ok) {
      if (result.conflict) metrics.recordConflict();
      else metrics.recordSyncFailure();
      res.status(result.conflict ? 409 : 500).json(result);
      return;
    }

    // Broadcast ONLY after a fresh Turso/SQLite transaction commits (skip duplicate acks)
    if (!result.deduplicated) {
      broadcastRevision(result.revision, deviceId, businessId);
    }
    res.json(result);
  });

  // Entity-level billing/order/inventory commit (eliminates global revision 409 conflicts)
  app.post('/api/sync/entity-commit', requireAuth, deviceRateLimit, async (req, res) => {
    const payload = req.body?.payload as EntityCommitPayload | undefined;
    const deviceId = req.body?.deviceId ? String(req.body.deviceId) : undefined;
    const clientMutationId = req.body?.clientMutationId
      ? String(req.body.clientMutationId).trim()
      : undefined;
    const mutationType = req.body?.mutationType
      ? String(req.body.mutationType).trim()
      : undefined;
    const authUser = (req as Request & { authUser?: AuthTokenPayload }).authUser;
    const businessId = authUser?.businessId ?? 'parota_co_main';

    if (
      !payload ||
      (!payload.bill &&
        !payload.order &&
        !payload.tableUpdate &&
        !payload.customer &&
        !payload.category &&
        !payload.removeCategoryId &&
        !payload.product &&
        !payload.removeProductId)
    ) {
      res.status(400).json({ error: 'Missing entity commit payload.' });
      return;
    }

    const result = await commitEntityBillingTransactional(db, payload, {
      clientMutationId,
      deviceId,
      businessId,
      mutationType,
      metrics,
    });

    if (!result.ok) {
      if (result.conflict) metrics.recordConflict();
      else metrics.recordSyncFailure();
      res.status(result.conflict ? 409 : 500).json(result);
      return;
    }

    if (!result.deduplicated) {
      broadcastRevision(result.revision, deviceId, businessId);
    }
    res.json(result);
  });

  return {
    app,
    httpServer,
    wss,
    metrics,
    broadcastRevision,
    close: () =>
      new Promise<void>((resolve) => {
        clearInterval(heartbeatTimer);
        for (const [bId, pending] of pendingBroadcasts.entries()) {
          clearTimeout(pending.timer);
          flushBroadcast(bId);
        }
        for (const ws of clients.keys()) {
          ws.close();
        }
        wss.close(() => {
          httpServer.close(() => resolve());
        });
      }),
  };
}
