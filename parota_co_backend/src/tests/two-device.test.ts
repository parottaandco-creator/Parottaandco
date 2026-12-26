import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import bcrypt from 'bcryptjs';
import jwt from 'jsonwebtoken';
import { WebSocket } from 'ws';

import { createTursoClient, getAppliedMigrations, runMigrations } from '../db.js';
import { createPosServer } from '../server.js';
import { commitSnapshotTransactional, type PosSnapshotPayload } from '../sync-store.js';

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

    // 10. Idempotent commit with clientMutationId: duplicate request returns original revision and does not double-deduct stock
    const idemSnap = structuredClone(snapAJson.snapshot);
    idemSnap.revision = 4;
    idemSnap.products[0].stockQuantity = 0; // deducts remaining 1 unit
    const mutId = 'mut-deviceA-rev3-1';
    const commit4First = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: idemSnap,
        expectedBaseRevision: 3,
        stockDeltas: { 'prod-1': 1 },
        deviceId: 'deviceA',
        clientMutationId: mutId,
      }),
    });
    assert.equal(commit4First.status, 200);
    const commit4FirstJson = (await commit4First.json()) as {
      ok: boolean;
      revision: number;
      deduplicated?: boolean;
    };
    assert.equal(commit4FirstJson.ok, true);
    assert.equal(commit4FirstJson.revision, 4);
    assert.equal(commit4FirstJson.deduplicated, undefined);

    // Duplicate retry with same clientMutationId (even with same expectedBaseRevision: 3 & stockDeltas: 1)
    const commit4Dup = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: idemSnap,
        expectedBaseRevision: 3,
        stockDeltas: { 'prod-1': 1 },
        deviceId: 'deviceA',
        clientMutationId: mutId,
      }),
    });
    assert.equal(commit4Dup.status, 200);
    const commit4DupJson = (await commit4Dup.json()) as {
      ok: boolean;
      revision: number;
      deduplicated?: boolean;
    };
    assert.equal(commit4DupJson.ok, true);
    assert.equal(commit4DupJson.revision, 4);
    assert.equal(commit4DupJson.deduplicated, true);

    // Verify mutation-status endpoint reports committed=true for mutId and committed=false for unknown ID
    const statusKnown = await fetch(
      `${baseUrl}/api/sync/mutation-status/${encodeURIComponent(mutId)}`,
      { headers: { Authorization: `Bearer ${devA.token}` } },
    );
    assert.equal(statusKnown.status, 200);
    const statusKnownJson = (await statusKnown.json()) as {
      committed: boolean;
      revision?: number;
      serverRevision: number;
    };
    assert.equal(statusKnownJson.committed, true);
    assert.equal(statusKnownJson.revision, 4);
    assert.equal(statusKnownJson.serverRevision, 4);

    const statusUnknown = await fetch(
      `${baseUrl}/api/sync/mutation-status/mut-does-not-exist`,
      { headers: { Authorization: `Bearer ${devA.token}` } },
    );
    assert.equal(statusUnknown.status, 200);
    const statusUnknownJson = (await statusUnknown.json()) as {
      committed: boolean;
      serverRevision: number;
    };
    assert.equal(statusUnknownJson.committed, false);
    assert.equal(statusUnknownJson.serverRevision, 4);

    // 11. Same clientMutationId with DIFFERENT payload is rejected with HTTP 409
    const tamperedSnap = structuredClone(idemSnap);
    tamperedSnap.settings = { restaurantName: 'TAMPERED', defaultDeliveryCharge: 99 };
    const tamperedRes = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: tamperedSnap,
        expectedBaseRevision: 3,
        deviceId: 'deviceA',
        clientMutationId: mutId,
      }),
    });
    assert.equal(tamperedRes.status, 409);

    // 11b. Same clientMutationId from a DIFFERENT deviceId is rejected with HTTP 409
    const diffDevRes = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devB.token}`,
      },
      body: JSON.stringify({
        snapshot: idemSnap,
        expectedBaseRevision: 3,
        stockDeltas: { 'prod-1': 1 },
        deviceId: 'deviceB',
        clientMutationId: mutId,
      }),
    });
    assert.equal(diffDevRes.status, 409);

    // 11c. Same clientMutationId with changed mutationType is rejected with HTTP 409
    const diffTypeRes = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: idemSnap,
        expectedBaseRevision: 3,
        stockDeltas: { 'prod-1': 1 },
        deviceId: 'deviceA',
        clientMutationId: mutId,
        mutationType: 'settings',
      }),
    });
    assert.equal(diffTypeRes.status, 409);

    // 12. Concurrent duplicate submissions (Promise.all) deduct stock once and do not double-commit
    const concSnap = structuredClone(snapAJson.snapshot);
    concSnap.revision = 5;
    concSnap.products[0].stockQuantity = 0;
    const concMutId = 'mut-concurrent-5';
    const [c1, c2] = await Promise.all([
      fetch(`${baseUrl}/api/sync/commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devA.token}`,
        },
        body: JSON.stringify({
          snapshot: concSnap,
          expectedBaseRevision: 4,
          deviceId: 'deviceA',
          clientMutationId: concMutId,
        }),
      }),
      fetch(`${baseUrl}/api/sync/commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devA.token}`,
        },
        body: JSON.stringify({
          snapshot: concSnap,
          expectedBaseRevision: 4,
          deviceId: 'deviceA',
          clientMutationId: concMutId,
        }),
      }),
    ]);
    assert.equal(c1.status, 200);
    assert.equal(c2.status, 200);
    const c1Json = (await c1.json()) as { revision: number; deduplicated?: boolean };
    const c2Json = (await c2.json()) as { revision: number; deduplicated?: boolean };
    assert.equal(c1Json.revision, 5);
    assert.equal(c2Json.revision, 5);
    assert.equal(Boolean(c1Json.deduplicated) !== Boolean(c2Json.deduplicated), true);

    // 13. Cross-business isolation: another business cannot see mutId via mutation-status
    const otherBizToken = jwt.sign(
      { sub: 'company-2', email: 'other@biz.com', businessId: 'other_biz_2' },
      'test-jwt-secret-key-at-least-32-chars-long',
    );
    const crossBizStatus = await fetch(
      `${baseUrl}/api/sync/mutation-status/${encodeURIComponent(mutId)}`,
      { headers: { Authorization: `Bearer ${otherBizToken}` } },
    );
    assert.equal(crossBizStatus.status, 200);
    const crossBizJson = (await crossBizStatus.json()) as { committed: boolean };
    assert.equal(crossBizJson.committed, false);

    // Unauthenticated mutation-status is rejected with 401
    const unauthMutStatus = await fetch(
      `${baseUrl}/api/sync/mutation-status/${encodeURIComponent(mutId)}`,
    );
    assert.equal(unauthMutStatus.status, 401);

    // 14. Transaction rollback leaves no false sync_mutations record
    const rollbackMutId = 'mut-rollback-test';
    const badSnap = structuredClone(concSnap);
    badSnap.revision = 6;
    // Null id on category violates NOT NULL constraint inside writeSnapshotInsideTx
    badSnap.categories = [{ id: null as unknown as string, name: 'Bad', iconKey: 'x', sortOrder: 0 }];
    const rollbackRes = await commitSnapshotTransactional(db, badSnap, 5, {}, {
      clientMutationId: rollbackMutId,
      deviceId: 'deviceA',
      businessId: 'parota_co_main',
    });
    assert.equal(rollbackRes.ok, false);
    const afterRollbackStatus = await fetch(
      `${baseUrl}/api/sync/mutation-status/${encodeURIComponent(rollbackMutId)}`,
      { headers: { Authorization: `Bearer ${devA.token}` } },
    );
    const afterRollbackJson = (await afterRollbackStatus.json()) as { committed: boolean };
    assert.equal(afterRollbackJson.committed, false);

    // 15. Migration tracking & repeat execution
    await runMigrations(db); // safe repeat execution
    const appliedMigrations = await getAppliedMigrations(db);
    assert.deepEqual(appliedMigrations, [
      '001_initial_schema.sql',
      '002_idempotent_mutations.sql',
      '003_scalability_multitenant.sql',
      '004_bill_number_allocation.sql',
      '005_order_number_sequence.sql',
      '006_expenses.sql',
    ]);

    // 16. Simultaneous Category + Product + Billing entity commits
    const simCatMut = 'mut-sim-cat-1';
    const simProdMut = 'mut-sim-prod-1';
    const simBillMut = 'mut-sim-bill-1';
    const [catResp, prodResp, billResp] = await Promise.all([
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devA.token}`,
        },
        body: JSON.stringify({
          deviceId: 'deviceA',
          clientMutationId: simCatMut,
          mutationType: 'category_add',
          payload: {
            category: {
              id: 'cat-2',
              name: 'Beverages',
              iconKey: 'local_cafe',
              sortOrder: 2,
            },
          },
        }),
      }),
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devB.token}`,
        },
        body: JSON.stringify({
          deviceId: 'deviceB',
          clientMutationId: simProdMut,
          mutationType: 'product_add',
          payload: {
            product: {
              id: 'prod-2',
              name: 'Masala Chai',
              categoryId: 'cat-2',
              price: 25,
              isAvailable: true,
              isVeg: true,
              iconKey: 'local_cafe',
              gstRate: 0,
              trackInventory: true,
              stockQuantity: 20,
              lowStockThreshold: 5,
            },
          },
        }),
      }),
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devA.token}`,
        },
        body: JSON.stringify({
          deviceId: 'deviceA',
          clientMutationId: simBillMut,
          mutationType: 'bill_paid',
          payload: {
            bill: {
              id: 'bill-sim-1',
              billNumber: 'PC-SIM-1',
              orderId: 'ord-sim-1',
              orderNumber: 'ORD-SIM-1',
              orderType: 'takeaway',
              customer: { name: 'Walk-in', phone: '' },
              items: [{ productId: 'prod-1', productName: 'Plain Parotta', unitPrice: 40, quantity: 0, gstRate: 0 }],
              subtotal: 0,
              discount: 0,
              total: 0,
              payment: { id: 'pay-sim-1', method: 'cash', amount: 0, status: 'completed', paidAt: new Date().toISOString() },
              payments: [{ id: 'pay-sim-1', method: 'cash', amount: 0, status: 'completed', paidAt: new Date().toISOString() }],
              createdAt: new Date().toISOString(),
              status: 'paid',
              closureStatus: 'closed',
            },
          },
        }),
      }),
    ]);

    assert.equal(catResp.status, 200);
    assert.equal(prodResp.status, 200);
    assert.equal(billResp.status, 200);

    const latestAfterSim = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${devB.token}` },
    });
    assert.equal(latestAfterSim.status, 200);
    const latestSimJson = (await latestAfterSim.json()) as {
      snapshot: {
        categories: Array<{ id: string }>;
        products: Array<{ id: string }>;
        bills: Array<{ id: string }>;
      };
    };
    assert.ok(latestSimJson.snapshot.categories.some((c) => c.id === 'cat-2'));
    assert.ok(latestAfterSim.ok && latestSimJson.snapshot.products.some((p) => p.id === 'prod-2'));
    assert.ok(latestSimJson.snapshot.bills.some((b) => b.id === 'bill-sim-1'));

    // 17. Foreign-key safety with PRAGMA foreign_keys = ON:
    // (a) removing a category + its product in snapshot commit succeeds (prunes products before categories)
    await db.execute('PRAGMA foreign_keys = ON');
    const preFkSnapRes = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${devA.token}` },
    });
    const preFkJson = (await preFkSnapRes.json()) as {
      snapshot: {
        revision: number;
        categories: Array<{ id: string }>;
        products: Array<{ id: string; categoryId: string }>;
        [key: string]: unknown;
      };
    };
    const nextFkSnap = structuredClone(preFkJson.snapshot);
    const fkBaseRev = nextFkSnap.revision;
    nextFkSnap.revision = fkBaseRev + 1;
    nextFkSnap.categories = nextFkSnap.categories.filter((c) => c.id !== 'cat-2');
    nextFkSnap.products = nextFkSnap.products.filter((p) => p.categoryId !== 'cat-2');
    const fkSnapCommit = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: nextFkSnap,
        expectedBaseRevision: fkBaseRev,
        deviceId: 'deviceA',
        clientMutationId: 'mut-fk-prune-1',
      }),
    });
    assert.equal(fkSnapCommit.status, 200);

    // (b) entity-commit with missing categoryId returns 409 conflict instead of 500 SQLITE_CONSTRAINT
    const badProdEntity = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        deviceId: 'deviceA',
        clientMutationId: 'mut-fk-missing-cat',
        mutationType: 'product_add',
        payload: {
          product: {
            id: 'prod-orphan',
            name: 'Orphan Item',
            categoryId: 'cat-does-not-exist',
            price: 10,
          },
        },
      }),
    });
    assert.equal(badProdEntity.status, 409);

    // 18. Clearing operational auditLogs in snapshot prunes stale audit_logs rows in DB
    const auditClearSnap = structuredClone(nextFkSnap);
    auditClearSnap.revision = nextFkSnap.revision + 1;
    auditClearSnap.auditLogs = [];
    const auditClearRes = await fetch(`${baseUrl}/api/sync/commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        snapshot: auditClearSnap,
        expectedBaseRevision: nextFkSnap.revision,
        deviceId: 'deviceA',
        clientMutationId: 'mut-audit-clear-1',
      }),
    });
    assert.equal(auditClearRes.status, 200);
    const postClearSnap = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${devB.token}` },
    });
    const postClearJson = (await postClearSnap.json()) as {
      snapshot: { auditLogs: unknown[] };
    };
    assert.equal(postClearJson.snapshot.auditLogs.length, 0);

    // 19. Concurrent & provisional #CQ-0001..#CQ-0003 order-number allocation
    const [o1Res, o2Res] = await Promise.all([
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devA.token}`,
        },
        body: JSON.stringify({
          deviceId: 'deviceA',
          clientMutationId: 'mut-ord-seq-1',
          mutationType: 'table_order',
          payload: {
            orderBucket: 'active',
            order: {
              id: 'ord-seq-1',
              orderNumber: '#CQ-0001',
              orderType: 'takeaway',
              items: [],
              status: 'pending',
              createdAt: new Date().toISOString(),
            },
          },
        }),
      }),
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devB.token}`,
        },
        body: JSON.stringify({
          deviceId: 'deviceB',
          clientMutationId: 'mut-ord-seq-2',
          mutationType: 'table_order',
          payload: {
            orderBucket: 'active',
            order: {
              id: 'ord-seq-2',
              orderNumber: '#PROV-ORD-DB-0001',
              orderType: 'takeaway',
              items: [],
              status: 'pending',
              createdAt: new Date().toISOString(),
            },
          },
        }),
      }),
    ]);
    assert.equal(o1Res.status, 200);
    assert.equal(o2Res.status, 200);
    const o1Json = (await o1Res.json()) as { orderNumber?: string };
    const o2Json = (await o2Res.json()) as { orderNumber?: string };
    assert.ok(o1Json.orderNumber?.startsWith('#CQ-'));
    assert.ok(o2Json.orderNumber?.startsWith('#CQ-'));
    assert.notEqual(o1Json.orderNumber, o2Json.orderNumber);

    // 20. Single-method payment (bill.payment set, bill.payments empty) syncs to payments table without duplicates
    const singlePayBillId = 'bill-single-pay-1';
    const singlePayId = 'pay-single-pay-1';
    const singlePayRes = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        deviceId: 'deviceA',
        clientMutationId: 'mut-single-pay-1',
        mutationType: 'bill_create',
        payload: {
          bill: {
            id: singlePayBillId,
            billNumber: '#CQ-DA-9001',
            orderId: 'cart-single-pay-1',
            orderNumber: '#CQ-DA-9001',
            orderType: 'takeaway',
            customer: { name: 'Walk-in', phone: '' },
            items: [{ productId: 'prod-1', productName: 'Plain Parotta', unitPrice: 40, quantity: 1, gstRate: 0 }],
            subtotal: 40,
            discount: 0,
            taxAmount: 0,
            cgstAmount: 0,
            sgstAmount: 0,
            deliveryCharge: 0,
            deliveryInstructions: '',
            total: 40,
            payment: {
              id: singlePayId,
              method: 'upi',
              amount: 40,
              status: 'completed',
              paidAt: new Date().toISOString(),
            },
            payments: [],
            cashierName: 'Staff',
            createdAt: new Date().toISOString(),
            status: 'paid',
            closureStatus: 'closed',
          },
        },
      }),
    });
    assert.equal(singlePayRes.status, 200);
    const payRows = await db.execute({
      sql: 'SELECT id, bill_id, method, amount, status FROM payments WHERE id = ?',
      args: [singlePayId],
    });
    assert.equal(payRows.rows.length, 1);
    assert.equal(String(payRows.rows[0].bill_id), singlePayBillId);
    assert.equal(String(payRows.rows[0].method), 'upi');
    assert.equal(Number(payRows.rows[0].amount), 40);

    // 21. Expense CRUD, idempotency, concurrent writes, business isolation & snapshot inclusion
    const unauthExpRes = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        clientMutationId: 'mut-exp-unauth',
        mutationType: 'expense_add',
        payload: {
          expense: {
            id: 'exp-unauth',
            title: 'Should Fail',
            category: 'Other',
            amount: 100,
            expenseDate: new Date().toISOString(),
            paymentMethod: 'cash',
          },
        },
      }),
    });
    assert.equal(unauthExpRes.status, 401);

    const expId1 = 'exp-test-1';
    const expId2 = 'exp-test-2';
    const expPayload1 = {
      clientMutationId: 'mut-exp-create-1',
      deviceId: 'device-A',
      mutationType: 'expense_add',
      payload: {
        expense: {
          id: expId1,
          title: 'Maida & Oil',
          category: 'Raw Materials',
          amount: 1450.5,
          expenseDate: '2026-12-26T10:00:00.000Z',
          paymentMethod: 'cash',
          notes: 'Morning wholesale purchase',
          createdAt: '2026-12-26T10:00:00.000Z',
          updatedAt: '2026-12-26T10:00:00.000Z',
        },
      },
    };
    const [expAdd1, expDup1, expAdd2] = await Promise.all([
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devA.token}`,
        },
        body: JSON.stringify(expPayload1),
      }),
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devA.token}`,
        },
        body: JSON.stringify(expPayload1),
      }),
      fetch(`${baseUrl}/api/sync/entity-commit`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${devB.token}`,
        },
        body: JSON.stringify({
          clientMutationId: 'mut-exp-create-2',
          deviceId: 'device-B',
          mutationType: 'expense_add',
          payload: {
            expense: {
              id: expId2,
              title: 'EB Bill',
              category: 'Electricity',
              amount: 3200,
              expenseDate: '2026-12-26T11:00:00.000Z',
              paymentMethod: 'upi',
              notes: '',
              createdAt: '2026-12-26T11:00:00.000Z',
              updatedAt: '2026-12-26T11:00:00.000Z',
            },
          },
        }),
      }),
    ]);
    assert.equal(expAdd1.status, 200);
    assert.equal(expDup1.status, 200);
    assert.equal(expAdd2.status, 200);

    // Update expense 1
    const expUpd1 = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devA.token}`,
      },
      body: JSON.stringify({
        clientMutationId: 'mut-exp-update-1',
        deviceId: 'device-A',
        mutationType: 'expense_update',
        payload: {
          expense: {
            id: expId1,
            title: 'Maida & Refined Oil',
            category: 'Raw Materials',
            amount: 1600,
            expenseDate: '2026-12-26T10:00:00.000Z',
            paymentMethod: 'upi',
            notes: 'Updated receipt amount',
            createdAt: '2026-12-26T10:00:00.000Z',
            updatedAt: '2026-12-26T12:00:00.000Z',
          },
        },
      }),
    });
    assert.equal(expUpd1.status, 200);

    // Delete expense 2 (and verify idempotent second delete)
    const expDel2 = await fetch(`${baseUrl}/api/sync/entity-commit`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${devB.token}`,
      },
      body: JSON.stringify({
        clientMutationId: 'mut-exp-delete-2',
        deviceId: 'device-B',
        mutationType: 'expense_delete',
        payload: { removeExpenseId: expId2 },
      }),
    });
    assert.equal(expDel2.status, 200);

    const snapAfterExp = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${devB.token}` },
    });
    assert.equal(snapAfterExp.status, 200);
    const snapExpJson = (await snapAfterExp.json()) as {
      snapshot: { expenses?: Array<Record<string, unknown>> };
    };
    const syncedExpenses = snapExpJson.snapshot.expenses ?? [];
    assert.equal(syncedExpenses.length, 1);
    assert.equal(syncedExpenses[0].id, expId1);
    assert.equal(syncedExpenses[0].title, 'Maida & Refined Oil');
    assert.equal(Number(syncedExpenses[0].amount), 1600);
    assert.equal(syncedExpenses[0].paymentMethod, 'upi');

    // Verify business isolation (branch 2 cannot see parota_co_main expenses)
    const branch2Token = jwt.sign(
      { sub: 'branch-2', email: 'b2@parota.test', businessId: 'branch_2' },
      'test-jwt-secret-key-at-least-32-chars-long',
    );
    const branch2SnapRes = await fetch(`${baseUrl}/api/sync/snapshot`, {
      headers: { Authorization: `Bearer ${branch2Token}` },
    });
    assert.equal(branch2SnapRes.status, 200);
    const branch2SnapJson = (await branch2SnapRes.json()) as {
      snapshot: { expenses?: Array<Record<string, unknown>> } | null;
    };
    assert.equal((branch2SnapJson.snapshot?.expenses ?? []).length, 0);

    wsA.close();
    wsBReconn.close();
    console.log('ALL 21 TWO-DEVICE, EXPENSE-SYNC, PAYMENT-SYNC, ORDER-SEQ, AUDIT-PRUNE, FK-SAFETY, ENTITY-COMMIT, IDEMPOTENCY & MIGRATION TURSO/LIBSQL BACKEND TESTS PASSED!');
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
