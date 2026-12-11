import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import bcrypt from 'bcryptjs';
import { WebSocket } from 'ws';

import { createTursoClient, runMigrations } from '../db.js';
import { createPosServer } from '../server.js';
import type { PosSnapshotPayload } from '../sync-store.js';

const testDbPath = path.resolve('./test_two_device_parota.db');

function makeBaseSnapshot(revision: number): PosSnapshotPayload {
  return {
    schemaVersion: 3,
    revision,
    nextBillSequence: 1001,
    settings: { restaurantName: 'PAROTA & CO.', defaultDeliveryCharge: 20 },
    categories: [{ id: 'cat-1', name: 'Parotta', iconKey: 'restaurant', sortOrder: 0 }],
    products: [
      {
        id: 'prod-1',
        name: 'Plain Parotta',
        categoryId: 'cat-1',
        price: 40,
        isAvailable: true,
        isVeg: true,
        iconKey: 'restaurant',
        gstRate: 0,
        trackInventory: true,
        stockQuantity: 2,
        lowStockThreshold: 1,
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

function waitForWsMessage(
  ws: WebSocket,
  predicate: (msg: Record<string, unknown>) => boolean,
  timeoutMs = 3000,
): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('WS timeout')), timeoutMs);
    const onMsg = (raw: WebSocket.RawData) => {
      const parsed = JSON.parse(raw.toString()) as Record<string, unknown>;
      if (predicate(parsed)) {
        clearTimeout(timer);
        ws.off('message', onMsg);
        resolve(parsed);
      }
    };
    ws.on('message', onMsg);
  });
}

async function run() {
  if (fs.existsSync(testDbPath)) fs.unlinkSync(testDbPath);

  const db = createTursoClient({ url: `file:${testDbPath}` });
  await runMigrations(db);

  // Initialize single authorized company account
  const hash = await bcrypt.hash('ParotaSecure#2026', 10);
  const now = new Date().toISOString();
  await db.execute({
    sql: `INSERT INTO company_account (id, email, password_hash, display_name, created_at, updated_at)
          VALUES (1, ?, ?, 'PAROTA & CO.', ?, ?)`,
    args: ['billing@parotaco.com', hash, now, now],
  });

  const server = createPosServer({
    db,
    jwtSecret: 'test-jwt-secret-key-at-least-32-chars-long',
  });

  await new Promise<void>((resolve) => server.httpServer.listen(0, '127.0.0.1', resolve));
  const addr = server.httpServer.address();
  assert(addr && typeof addr !== 'string');
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  const wsBaseUrl = `ws://127.0.0.1:${addr.port}/ws`;

  try {
    // 10. Unauthenticated API & WebSocket requests are rejected
    const unauthSnap = await fetch(`${baseUrl}/api/sync/snapshot`);
    assert.equal(unauthSnap.status, 401);

    const unauthWs = new WebSocket(`${wsBaseUrl}?token=bad-token&deviceId=rogue`);
    const closeCode = await new Promise<number>((resolve) =>
      unauthWs.on('close', (code) => resolve(code)),
    );
    assert.equal(closeCode, 4001);

    // 1. Both Device A and Device B log in simultaneously with the same company credentials
    const login = async () => {
      const r = await fetch(`${baseUrl}/api/auth/login`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          email: 'billing@parotaco.com',
          password: 'ParotaSecure#2026',
        }),
      });
      assert.equal(r.status, 200);
      return (await r.json()) as { token: string };
    };
    const devA = await login();
    const devB = await login();
    assert(devA.token && devB.token);

    // Connect both WebSockets
    const wsA = new WebSocket(`${wsBaseUrl}?token=${devA.token}&deviceId=deviceA`);
    const wsB = new WebSocket(`${wsBaseUrl}?token=${devB.token}&deviceId=deviceB`);
    await Promise.all([
      waitForWsMessage(wsA, (m) => m.type === 'CONNECTED'),
      waitForWsMessage(wsB, (m) => m.type === 'CONNECTED'),
    ]);

    // One-time migration from Device A
    const migA = await fetch(`${baseUrl}/api/sync/migrate`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({ snapshot: makeBaseSnapshot(1), deviceId: 'deviceA' }),
    });
    const migAData = (await migA.json()) as { migrated: boolean; snapshot: PosSnapshotPayload };
    assert.equal(migAData.migrated, true);

    // Device B calling migrate does NOT overwrite or duplicate
    const migB = await fetch(`${baseUrl}/api/sync/migrate`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devB.token}`,
      },
      body: JSON.stringify({ snapshot: makeBaseSnapshot(0), deviceId: 'deviceB' }),
    });
    const migBData = (await migB.json()) as { migrated: boolean; snapshot: PosSnapshotPayload };
    assert.equal(migBData.migrated, false);
    assert.equal(migBData.snapshot.revision, 1);

    // 2 & 3. Device A creates a deferred delivery order (stock 2 -> 1); Device B receives WS update
    const snap2 = makeBaseSnapshot(2);
    snap2.products[0].stockQuantity = 1;
    snap2.bills = [
      {
        id: 'bill-1',
        billNumber: '#CQ-1001',
        orderId: 'del-1',
        orderNumber: '#CQ-1001',
        orderType: 'delivery',
        customer: { id: 'c1', name: 'Kiran', phone: '9876543210' },
        items: [{ productId: 'prod-1', productName: 'Plain Parotta', unitPrice: 40, quantity: 1, gstRate: 0 }],
        subtotal: 40,
        discount: 0,
        taxAmount: 0,
        cgstAmount: 0,
        sgstAmount: 0,
        deliveryCharge: 20,
        total: 60,
        payment: { id: 'p0', method: 'cod', amount: 0, status: 'pending', paidAt: now },
        payments: [],
        cashierName: 'PAROTA & CO.',
        createdAt: now,
        status: 'pending',
        closureStatus: 'open',
      },
    ];

    const wsBNotif = waitForWsMessage(wsB, (m) => m.type === 'SNAPSHOT_UPDATED' && m.revision === 2);
    const commit2 = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: snap2,
        expectedBaseRevision: 1,
        stockDeltas: { 'prod-1': 1 },
        deviceId: 'deviceA',
      }),
    });
    assert.equal(commit2.status, 200);
    await wsBNotif;

    const snapBRes = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${devB.token}` },
    });
    const snapBJson = (await snapBRes.json()) as { snapshot: PosSnapshotPayload };
    assert.equal(snapBJson.snapshot.bills.length, 1);
    assert.equal(snapBJson.snapshot.bills[0].status, 'pending');
    assert.equal(snapBJson.snapshot.products[0].stockQuantity, 1);

    // 4 & 5. Device B collects Cash payment -> Device A receives WS update & sees Paid
    const snap3 = structuredClone(snapBJson.snapshot);
    snap3.revision = 3;
    snap3.bills[0].status = 'paid';
    snap3.bills[0].payment = { id: 'pay-1', method: 'cash', amount: 60, status: 'completed', paidAt: now };
    snap3.bills[0].payments = [snap3.bills[0].payment];

    const wsANotif = waitForWsMessage(wsA, (m) => m.type === 'SNAPSHOT_UPDATED' && m.revision === 3);
    const commit3 = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devB.token}`,
      },
      body: JSON.stringify({
        snapshot: snap3,
        expectedBaseRevision: 2,
        deviceId: 'deviceB',
      }),
    });
    assert.equal(commit3.status, 200);
    await wsANotif;

    const snapARes = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${devA.token}` },
    });
    const snapAJson = (await snapARes.json()) as { snapshot: PosSnapshotPayload };
    assert.equal(snapAJson.snapshot.bills[0].status, 'paid');

    // 6, 7 & 8. Simultaneous stock deductions cannot oversell (1 unit left; requesting 2 fails with 409)
    const oversellSnap = structuredClone(snapAJson.snapshot);
    oversellSnap.revision = 4;
    oversellSnap.products[0].stockQuantity = 0;
    const oversellRes = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: oversellSnap,
        expectedBaseRevision: 3,
        stockDeltas: { 'prod-1': 2 }, // only 1 in DB!
        deviceId: 'deviceA',
      }),
    });
    assert.equal(oversellRes.status, 409);

    // 9. Reconnection with stale lastRevision triggers SYNC_REQUIRED without duplicating data
    wsB.close();
    const wsBReconn = new WebSocket(
      `${wsBaseUrl}?token=${devB.token}&deviceId=deviceB&lastRevision=1`,
    );
    const syncReq = await waitForWsMessage(wsBReconn, (m) => m.type === 'SYNC_REQUIRED');
    assert.equal(syncReq.revision, 3);

    wsA.close();
    wsBReconn.close();
    console.log('ALL 10 TWO-DEVICE TURSO/LIBSQL BACKEND TESTS PASSED!');
  } finally {
    await server.close();
    db.close();
    try {
      if (fs.existsSync(testDbPath)) fs.unlinkSync(testDbPath);
    } catch {
      // Windows libSQL handle release delay
    }
  }
}

run().catch((err) => {
  console.error('Backend test failed:', err);
  process.exit(1);
});
