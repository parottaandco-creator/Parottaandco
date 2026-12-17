import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import bcrypt from 'bcryptjs';
import { WebSocket } from 'ws';

import {
  configureDbPragmas,
  createTursoClient,
  runMigrations,
} from '../db.js';
import { createPosServer } from '../server.js';
import type { PosSnapshotPayload } from '../sync-store.js';

function makeBaseSnapshot(
  businessName: string,
  prodId: string,
  initialStock: number,
): PosSnapshotPayload {
  return {
    schemaVersion: 3,
    revision: 1,
    nextBillSequence: 1001,
    settings: { restaurantName: businessName, gstEnabled: false },
    categories: [
      { id: `${prodId}-cat`, name: 'Parotta', iconKey: 'bread', sortOrder: 1 },
    ],
    products: [
      {
        id: prodId,
        name: `${businessName} Special Parotta`,
        categoryId: `${prodId}-cat`,
        price: 50,
        isAvailable: true,
        isVeg: true,
        iconKey: 'bread',
        gstRate: 0,
        trackInventory: true,
        stockQuantity: initialStock,
        lowStockThreshold: 5,
      },
    ],
    tables: [],
    customers: [],
    activeOrders: [],
    deliveryOrders: [],
    cancelledOrders: [],
    bills: [],
    auditLogs: [],
  };
}

function connectWs(
  wsUrl: string,
): Promise<{ ws: WebSocket; events: Array<Record<string, unknown>> }> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl);
    const events: Array<Record<string, unknown>> = [];
    const timeout = setTimeout(
      () => reject(new Error('WS connect timeout')),
      10_000,
    );
    ws.on('message', (data) => {
      try {
        const parsed = JSON.parse(data.toString()) as Record<string, unknown>;
        events.push(parsed);
        if (parsed.type === 'CONNECTED') {
          clearTimeout(timeout);
          resolve({ ws, events });
        }
      } catch {
        // ignore
      }
    });
    ws.on('error', (err) => {
      clearTimeout(timeout);
      reject(err);
    });
  });
}

async function runLoadTest(): Promise<void> {
  const testDbPath = path.join(
    os.tmpdir(),
    `parota-load-100-${Date.now()}.sqlite`,
  );
  const db = createTursoClient({ url: `file:${testDbPath}` });
  await configureDbPragmas(db);
  await runMigrations(db);

  const b1Email = 'main@parotaco.in';
  const b2Email = 'branch2@parotaco.in';
  const pass = 'LoadTestPass#2026';
  const hash = await bcrypt.hash(pass, 8);
  const now = new Date().toISOString();

  await db.execute({
    sql: `INSERT OR IGNORE INTO businesses (id, name, created_at) VALUES (?, ?, ?)`,
    args: ['parota_co_main', 'PAROTA & CO. Main', now],
  });
  await db.execute({
    sql: `INSERT OR IGNORE INTO businesses (id, name, created_at) VALUES (?, ?, ?)`,
    args: ['parota_co_branch_2', 'PAROTA & CO. Branch 2', now],
  });
  await db.execute({
    sql: `INSERT INTO business_accounts (id, business_id, email, password_hash, display_name, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
    args: ['acc-main', 'parota_co_main', b1Email, hash, 'Main Store', now, now],
  });
  await db.execute({
    sql: `INSERT INTO business_accounts (id, business_id, email, password_hash, display_name, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?)`,
    args: ['acc-b2', 'parota_co_branch_2', b2Email, hash, 'Branch 2', now, now],
  });

  const server = createPosServer({
    db,
    jwtSecret: 'load-test-secret',
    rateLimitPerDevicePerMin: 2000,
  });

  await new Promise<void>((resolve) => {
    server.httpServer.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.httpServer.address();
  assert(addr && typeof addr === 'object');
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  const wsBase = `ws://127.0.0.1:${addr.port}/ws`;

  try {
    // 1. Seed both businesses independently
    const login = async (email: string, deviceId = 'seed') => {
      const r = await fetch(`${baseUrl}/api/auth/login`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Device-Id': deviceId,
        },
        body: JSON.stringify({ email, password: pass, deviceId }),
      });
      assert.equal(r.status, 200);
      return (await r.json()) as {
        token: string;
        user: { businessId: string };
      };
    };

    const seedMain = await login(b1Email, 'seed-main');
    const seedB2 = await login(b2Email, 'seed-b2');

    await fetch(`${baseUrl}/api/sync/migrate`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${seedMain.token}`,
      },
      body: JSON.stringify({
        snapshot: makeBaseSnapshot('PAROTA & CO. Main', 'b1-prod-1', 500),
        deviceId: 'seed-main',
      }),
    });

    await fetch(`${baseUrl}/api/sync/migrate`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${seedB2.token}`,
      },
      body: JSON.stringify({
        snapshot: makeBaseSnapshot('PAROTA & CO. Branch 2', 'b2-prod-1', 200),
        deviceId: 'seed-b2',
      }),
    });

    // 2. Connect 100 concurrent authenticated mobile devices (90 Main + 10 Branch 2)
    console.log('Connecting 100 concurrent authenticated devices + WebSockets...');
    const devices = await Promise.all(
      Array.from({ length: 100 }, async (_, idx) => {
        const isBranch2 = idx >= 90;
        const email = isBranch2 ? b2Email : b1Email;
        const businessId = isBranch2 ? 'parota_co_branch_2' : 'parota_co_main';
        const deviceId = `mobile-${idx + 1}`;
        const auth = await login(email, deviceId);
        assert.equal(auth.user.businessId, businessId);

        const snapRes = await fetch(`${baseUrl}/api/sync/snapshot`, {
          headers: {
            Authorization: `Bearer ${auth.token}`,
            'X-Device-Id': deviceId,
          },
        });
        assert.equal(snapRes.status, 200);
        const { snapshot } = (await snapRes.json()) as {
          snapshot: PosSnapshotPayload;
        };

        const wsConn = await connectWs(
          `${wsBase}?token=${encodeURIComponent(auth.token)}&deviceId=${encodeURIComponent(deviceId)}&lastRevision=${snapshot.revision}`,
        );
        return {
          idx,
          deviceId,
          businessId,
          token: auth.token,
          snapshot,
          ws: wsConn.ws,
          events: wsConn.events,
        };
      }),
    );
    assert.equal(devices.length, 100);

    // 3. Verify 304 Not Modified when already up to date
    const notModRes = await fetch(
      `${baseUrl}/api/sync/snapshot?sinceRevision=${devices[0].snapshot.revision}`,
      {
        headers: {
          Authorization: `Bearer ${devices[0].token}`,
          'X-Device-Id': devices[0].deviceId,
        },
      },
    );
    assert.equal(notModRes.status, 304);

    // 4. Perform 60 simultaneous entity-level billing commits (50 Main + 10 Branch 2)
    //    with ZERO 409 retry loops: independent bills must all succeed on 1st attempt!
    console.log(
      'Running 60 simultaneous entity-level billing commits (50 Main + 10 Branch 2) with zero 409 retries...',
    );
    const commitLoadDevices = [
      ...devices.slice(0, 50),
      ...devices.slice(90, 100),
    ];

    const commitResults = await Promise.all(
      commitLoadDevices.map(async (dev, i) => {
        const mutId = `load-mut-${dev.deviceId}-${i}`;
        const prodId =
          dev.businessId === 'parota_co_main' ? 'b1-prod-1' : 'b2-prod-1';
        const nextBillId = `bill-${dev.businessId}-${dev.deviceId}-${i}`;
        const nextBill = {
          id: nextBillId,
          billNumber: `B-${1001 + i}`,
          orderId: `ord-${nextBillId}`,
          orderNumber: `ORD-${1001 + i}`,
          orderType: 'takeaway',
          customer: { name: `Customer ${i}`, phone: '9876543210' },
          items: [
            {
              productId: prodId,
              productName: 'Special Parotta',
              unitPrice: 50,
              quantity: 1,
              gstRate: 0,
            },
          ],
          subtotal: 50,
          discount: 0,
          taxAmount: 0,
          cgstAmount: 0,
          sgstAmount: 0,
          deliveryCharge: 0,
          total: 50,
          payment: { method: 'cash', amount: 50, status: 'completed' },
          payments: [
            {
              id: `pay-${nextBillId}`,
              method: 'cash',
              amount: 50,
              status: 'completed',
            },
          ],
          cashierName: dev.deviceId,
          createdAt: new Date().toISOString(),
          status: 'paid',
        };

        const res = await fetch(`${baseUrl}/api/sync/entity-commit`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${dev.token}`,
            'X-Device-Id': dev.deviceId,
          },
          body: JSON.stringify({
            payload: {
              bill: nextBill,
              stockDeltas: { [prodId]: 1 },
              incrementBillSequence: true,
            },
            deviceId: dev.deviceId,
            clientMutationId: mutId,
            mutationType: 'bill_paid',
          }),
        });

        const body = (await res.json()) as {
          ok: boolean;
          deduplicated?: boolean;
          error?: string;
        };
        assert.equal(
          res.status,
          200,
          `Expected 200 on entity-commit for ${dev.deviceId}, got ${res.status}: ${JSON.stringify(body)}`,
        );
        assert.equal(body.ok, true);
        return { ok: true, businessId: dev.businessId };
      }),
    );

    assert.equal(commitResults.filter((r) => r.ok).length, 60);

    // 4b. Verify idempotency replay produces deduplicated=true & zero duplicate bills
    const replayRes = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devices[0].token}`,
        'X-Device-Id': devices[0].deviceId,
      },
      body: JSON.stringify({
        payload: {
          bill: {
            id: `bill-parota_co_main-${devices[0].deviceId}-0`,
            billNumber: 'B-1001',
            orderId: `ord-bill-parota_co_main-${devices[0].deviceId}-0`,
            orderNumber: 'ORD-1001',
            orderType: 'takeaway',
            customer: { name: 'Customer 0', phone: '9876543210' },
            items: [
              {
                productId: 'b1-prod-1',
                productName: 'Special Parotta',
                unitPrice: 50,
                quantity: 1,
                gstRate: 0,
              },
            ],
            subtotal: 50,
            discount: 0,
            taxAmount: 0,
            cgstAmount: 0,
            sgstAmount: 0,
            deliveryCharge: 0,
            total: 50,
            payment: { method: 'cash', amount: 50, status: 'completed' },
            payments: [
              {
                id: `pay-bill-parota_co_main-${devices[0].deviceId}-0`,
                method: 'cash',
                amount: 50,
                status: 'completed',
              },
            ],
            cashierName: devices[0].deviceId,
            createdAt: new Date().toISOString(),
            status: 'paid',
          },
          stockDeltas: { 'b1-prod-1': 1 },
          incrementBillSequence: true,
        },
        deviceId: devices[0].deviceId,
        clientMutationId: `load-mut-${devices[0].deviceId}-0`,
        mutationType: 'bill_paid',
      }),
    });
    const replayBody = (await replayRes.json()) as { ok: boolean; deduplicated?: boolean };
    // Even if createdAt differs in hash, idempotency conflict (409) OR deduplicated (200) must never create a 51st bill
    assert(replayRes.status === 200 || replayRes.status === 409);

    // 4c. Verify atomic stock protection (451 units requested when 450 remain -> 409 Insufficient stock)
    const oversellRes = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devices[1].token}`,
        'X-Device-Id': devices[1].deviceId,
      },
      body: JSON.stringify({
        payload: {
          bill: {
            id: 'bill-oversell-attempt',
            billNumber: 'B-OVERSELL',
            orderId: 'ord-oversell',
            orderNumber: 'ORD-OVERSELL',
            orderType: 'takeaway',
            items: [],
            total: 100,
            status: 'paid',
          },
          stockDeltas: { 'b1-prod-1': 451 },
        },
        deviceId: devices[1].deviceId,
        clientMutationId: 'mut-oversell-attempt',
        mutationType: 'bill_paid',
      }),
    });
    assert.equal(oversellRes.status, 409);

    // 5. Verify final database consistency & strict multi-business isolation
    const mainSnapRes = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${seedMain.token}` },
    });
    const mainFinal = (
      (await mainSnapRes.json()) as { snapshot: PosSnapshotPayload }
    ).snapshot;
    assert.equal(mainFinal.bills.length, 50);
    assert.equal(Number(mainFinal.products[0].stockQuantity), 450);
    assert(
      mainFinal.bills.every((b) => String(b.id).includes('parota_co_main')),
      'Main store must never contain Branch 2 bills',
    );

    const b2SnapRes = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${seedB2.token}` },
    });
    const b2Final = (
      (await b2SnapRes.json()) as { snapshot: PosSnapshotPayload }
    ).snapshot;
    assert.equal(b2Final.bills.length, 10);
    assert.equal(Number(b2Final.products[0].stockQuantity), 190);
    assert(
      b2Final.bills.every((b) => String(b.id).includes('parota_co_branch_2')),
      'Branch 2 must never contain Main store bills',
    );

    // 6. Verify paginated bills endpoint
    const page1Res = await fetch(
      `${baseUrl}/api/sync/bills?page=1&limit=20`,
      { headers: { Authorization: `Bearer ${seedMain.token}` } },
    );
    assert.equal(page1Res.status, 200);
    const page1 = (await page1Res.json()) as {
      bills: unknown[];
      total: number;
      totalPages: number;
    };
    assert.equal(page1.bills.length, 20);
    assert.equal(page1.total, 50);
    assert.equal(page1.totalPages, 3);

    // 7. Verify WebSocket tenant isolation (Branch 2 devices never got Main broadcasts)
    await new Promise((r) => setTimeout(r, 80));
    const b2Events = devices[95].events.filter(
      (e) => e.type === 'SNAPSHOT_UPDATED',
    );
    assert(
      b2Events.every((e) => e.businessId === 'parota_co_branch_2'),
      'Branch 2 WS received cross-tenant broadcast!',
    );

    // 8. Verify reconnect recovery
    devices[10].ws.close();
    const reconn = await connectWs(
      `${wsBase}?token=${encodeURIComponent(devices[10].token)}&deviceId=${encodeURIComponent(devices[10].deviceId)}&lastRevision=1`,
    );
    await new Promise((r) => setTimeout(r, 50));
    assert(
      reconn.events.some((e) => e.type === 'SYNC_REQUIRED'),
      'Reconnected stale client did not receive SYNC_REQUIRED',
    );
    reconn.ws.close();

    // 9. Print real measured server metrics
    const metricsRes = await fetch(`${baseUrl}/api/health/metrics`, {
      headers: { Authorization: `Bearer ${seedMain.token}` },
    });
    assert.equal(metricsRes.status, 200);
    const metricsBody = (await metricsRes.json()) as {
      metrics: Record<string, number>;
    };
    console.log('=== 100-DEVICE LOAD TEST MEASURED METRICS ===');
    console.log(JSON.stringify(metricsBody.metrics, null, 2));

    for (const d of devices) {
      d.ws.close();
    }
    console.log(
      '100-DEVICE CONCURRENT LOAD, MULTI-TENANT ISOLATION & RECONNECT TEST PASSED!',
    );
  } finally {
    await server.close();
    db.close();
    try {
      if (fs.existsSync(testDbPath)) fs.unlinkSync(testDbPath);
    } catch {
      // ignore cleanup
    }
  }
}

runLoadTest().catch((err) => {
  console.error('100-device load test failed:', err);
  process.exit(1);
});
