import crypto from 'node:crypto';
import type { Client, Transaction } from '@libsql/client';

export interface PosSnapshotPayload {
  schemaVersion: number;
  revision: number;
  settings: Record<string, unknown>;
  categories: Array<Record<string, unknown>>;
  products: Array<Record<string, unknown>>;
  tables: Array<Record<string, unknown>>;
  customers: Array<Record<string, unknown>>;
  activeOrders: Array<Record<string, unknown>>;
  deliveryOrders: Array<Record<string, unknown>>;
  cancelledOrders: Array<Record<string, unknown>>;
  bills: Array<Record<string, unknown>>;
  auditLogs: Array<Record<string, unknown>>;
  nextBillSequence: number;
}

export interface CommitResult {
  ok: boolean;
  conflict?: boolean;
  deduplicated?: boolean;
  error?: string;
  revision: number;
  clientMutationId?: string;
  latestSnapshot?: PosSnapshotPayload;
}

type SqlExecutor = Client | Transaction;

export async function readFullSnapshot(
  exec: SqlExecutor,
): Promise<PosSnapshotPayload | null> {
  const metaRes = await exec.execute(
    'SELECT schema_version, revision, next_bill_sequence, settings_json FROM business_settings WHERE id = 1',
  );
  if (metaRes.rows.length === 0) return null;
  const meta = metaRes.rows[0];

  const [
    catRes,
    prodRes,
    tblRes,
    custRes,
    ordRes,
    billRes,
    logRes,
  ] = await Promise.all([
    exec.execute('SELECT * FROM categories ORDER BY sort_order ASC, name ASC'),
    exec.execute('SELECT * FROM products ORDER BY name ASC'),
    exec.execute('SELECT * FROM restaurant_tables ORDER BY label ASC'),
    exec.execute('SELECT * FROM customers ORDER BY updated_at DESC'),
    exec.execute('SELECT * FROM orders ORDER BY created_at DESC'),
    exec.execute('SELECT * FROM bills ORDER BY created_at DESC'),
    exec.execute('SELECT * FROM audit_logs ORDER BY timestamp DESC LIMIT 200'),
  ]);

  const activeOrders: Array<Record<string, unknown>> = [];
  const deliveryOrders: Array<Record<string, unknown>> = [];
  const cancelledOrders: Array<Record<string, unknown>> = [];

  for (const r of ordRes.rows) {
    const obj: Record<string, unknown> = {
      id: r.id,
      orderNumber: r.order_number,
      orderType: r.order_type,
      tableId: r.table_id ?? null,
      tableLabel: r.table_label ?? null,
      customer: JSON.parse(String(r.customer_json || '{}')),
      items: JSON.parse(String(r.items_json || '[]')),
      discount: Number(r.discount ?? 0),
      deliveryCharge: Number(r.delivery_charge ?? 0),
      deliveryInstructions: String(r.delivery_instructions ?? ''),
      deliveryStatus: r.delivery_status ?? null,
      paymentStatus: String(r.payment_status ?? 'pending'),
      paymentMethod: r.payment_method ?? null,
      billId: r.bill_id ?? null,
      gstEnabled: Number(r.gst_enabled ?? 0) === 1,
      status: String(r.status ?? 'pending'),
      cancellationReason: r.cancellation_reason ?? null,
      createdAt: String(r.created_at),
    };
    if (r.bucket === 'active') activeOrders.push(obj);
    else if (r.bucket === 'delivery') deliveryOrders.push(obj);
    else cancelledOrders.push(obj);
  }

  return {
    schemaVersion: Number(meta.schema_version ?? 3),
    revision: Number(meta.revision ?? 0),
    nextBillSequence: Number(meta.next_bill_sequence ?? 1001),
    settings: JSON.parse(String(meta.settings_json || '{}')),
    categories: catRes.rows.map((r) => ({
      id: r.id,
      name: r.name,
      iconKey: r.icon_key,
      sortOrder: Number(r.sort_order ?? 0),
    })),
    products: prodRes.rows.map((r) => ({
      id: r.id,
      name: r.name,
      categoryId: r.category_id,
      price: Number(r.price ?? 0),
      isAvailable: Number(r.is_available ?? 1) === 1,
      isVeg: Number(r.is_veg ?? 1) === 1,
      iconKey: r.icon_key,
      gstRate: Number(r.gst_rate ?? 0),
      trackInventory: Number(r.track_inventory ?? 0) === 1,
      stockQuantity: Number(r.stock_quantity ?? 0),
      lowStockThreshold: Number(r.low_stock_threshold ?? 5),
    })),
    tables: tblRes.rows.map((r) => ({
      id: r.id,
      label: r.label,
      seats: Number(r.seats ?? 4),
      status: r.status,
      activeOrderId: r.active_order_id ?? null,
      note: String(r.note ?? ''),
    })),
    customers: custRes.rows.map((r) => ({
      id: r.id,
      name: r.name,
      phone: r.phone,
      houseNo: String(r.house_no ?? ''),
      streetArea: String(r.street_area ?? ''),
      addressLine: String(r.address_line ?? ''),
      landmark: String(r.landmark ?? ''),
      instructions: String(r.instructions ?? ''),
      updatedAt: String(r.updated_at),
    })),
    activeOrders,
    deliveryOrders,
    cancelledOrders,
    bills: billRes.rows.map((r) => ({
      id: r.id,
      billNumber: r.bill_number,
      orderId: r.order_id,
      orderNumber: r.order_number,
      orderType: r.order_type,
      tableId: r.table_id ?? null,
      tableLabel: r.table_label ?? null,
      customer: JSON.parse(String(r.customer_json || '{}')),
      items: JSON.parse(String(r.items_json || '[]')),
      subtotal: Number(r.subtotal ?? 0),
      discount: Number(r.discount ?? 0),
      taxAmount: Number(r.tax_amount ?? 0),
      cgstAmount: Number(r.cgst_amount ?? 0),
      sgstAmount: Number(r.sgst_amount ?? 0),
      deliveryCharge: Number(r.delivery_charge ?? 0),
      deliveryInstructions: String(r.delivery_instructions ?? ''),
      total: Number(r.total ?? 0),
      payment: JSON.parse(String(r.payment_json || '{}')),
      payments: JSON.parse(String(r.payments_json || '[]')),
      cashierName: String(r.cashier_name ?? 'Staff'),
      createdAt: String(r.created_at),
      status: String(r.status ?? 'pending'),
      closureStatus: String(r.closure_status ?? 'open'),
      closedAt: r.closed_at ?? null,
      closedBy: r.closed_by ?? null,
      editHistory: JSON.parse(String(r.edit_history_json || '[]')),
      isPrinted: Number(r.is_printed ?? 0) === 1,
      whatsappStatus: String(r.whatsapp_status ?? 'notSent'),
      whatsappStatusNote: r.whatsapp_status_note ?? null,
      whatsappUpdatedAt: r.whatsapp_updated_at ?? null,
      refundReason: r.refund_reason ?? null,
      refundedAt: r.refunded_at ?? null,
      refundedBy: r.refunded_by ?? null,
      isSampleRecord: Number(r.is_sample_record ?? 0) === 1,
    })),
    auditLogs: logRes.rows.map((r) => ({
      id: r.id,
      timestamp: String(r.timestamp),
      actorName: String(r.actor_name),
      actorRole: String(r.actor_role),
      action: String(r.action),
      details: String(r.details),
    })),
  };
}

async function writeSnapshotInsideTx(
  tx: Transaction,
  snapshot: PosSnapshotPayload,
  nowIso: string,
  markMigrated: boolean,
): Promise<void> {
  await tx.execute({
    sql: `INSERT INTO business_settings (id, schema_version, revision, next_bill_sequence, settings_json, migrated_at, updated_at)
          VALUES (1, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(id) DO UPDATE SET
            schema_version = excluded.schema_version,
            revision = excluded.revision,
            next_bill_sequence = excluded.next_bill_sequence,
            settings_json = excluded.settings_json,
            migrated_at = COALESCE(business_settings.migrated_at, excluded.migrated_at),
            updated_at = excluded.updated_at`,
    args: [
      snapshot.schemaVersion ?? 3,
      snapshot.revision,
      snapshot.nextBillSequence ?? 1001,
      JSON.stringify(snapshot.settings ?? {}),
      markMigrated ? nowIso : null,
      nowIso,
    ],
  });

  // Replace normalized tables atomically within the same SQL write transaction
  await tx.execute('DELETE FROM order_items');
  await tx.execute('DELETE FROM orders');
  await tx.execute('DELETE FROM payments');
  await tx.execute('DELETE FROM refunds');
  await tx.execute('DELETE FROM bills');
  await tx.execute('DELETE FROM restaurant_tables');
  await tx.execute('DELETE FROM customers');
  await tx.execute('DELETE FROM products');
  await tx.execute('DELETE FROM categories');
  await tx.execute('DELETE FROM audit_logs');

  for (const c of snapshot.categories ?? []) {
    await tx.execute({
      sql: 'INSERT INTO categories (id, name, icon_key, sort_order, updated_at) VALUES (?, ?, ?, ?, ?)',
      args: [
        String(c.id),
        String(c.name ?? ''),
        String(c.iconKey ?? 'restaurant'),
        Number(c.sortOrder ?? 0),
        nowIso,
      ],
    });
  }

  for (const p of snapshot.products ?? []) {
    await tx.execute({
      sql: `INSERT INTO products (id, name, category_id, price, is_available, is_veg, icon_key, gst_rate, track_inventory, stock_quantity, low_stock_threshold, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        String(p.id),
        String(p.name ?? ''),
        String(p.categoryId ?? ''),
        Number(p.price ?? 0),
        p.isAvailable === false ? 0 : 1,
        p.isVeg === false ? 0 : 1,
        String(p.iconKey ?? 'restaurant'),
        Number(p.gstRate ?? 0),
        p.trackInventory === true ? 1 : 0,
        Number(p.stockQuantity ?? 0),
        Number(p.lowStockThreshold ?? 5),
        nowIso,
      ],
    });
  }

  for (const t of snapshot.tables ?? []) {
    await tx.execute({
      sql: `INSERT INTO restaurant_tables (id, label, seats, status, active_order_id, note, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)`,
      args: [
        String(t.id),
        String(t.label ?? ''),
        Number(t.seats ?? 4),
        String(t.status ?? 'available'),
        t.activeOrderId ? String(t.activeOrderId) : null,
        String(t.note ?? ''),
        nowIso,
      ],
    });
  }

  for (const c of snapshot.customers ?? []) {
    const cid = String(c.id || c.phone || '');
    if (!cid) continue;
    await tx.execute({
      sql: `INSERT INTO customers (id, name, phone, house_no, street_area, address_line, landmark, instructions, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        cid,
        String(c.name ?? ''),
        String(c.phone ?? ''),
        String(c.houseNo ?? ''),
        String(c.streetArea ?? ''),
        String(c.addressLine ?? ''),
        String(c.landmark ?? ''),
        String(c.instructions ?? ''),
        String(c.updatedAt ?? nowIso),
      ],
    });
  }

  const insertOrderBucket = async (
    bucket: 'active' | 'delivery' | 'cancelled',
    list: Array<Record<string, unknown>>,
  ) => {
    for (const o of list ?? []) {
      const items = Array.isArray(o.items) ? o.items : [];
      await tx.execute({
        sql: `INSERT INTO orders (id, bucket, order_number, order_type, table_id, table_label, customer_json, items_json, discount, delivery_charge, delivery_instructions, delivery_status, payment_status, payment_method, bill_id, gst_enabled, status, cancellation_reason, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        args: [
          String(o.id),
          bucket,
          String(o.orderNumber ?? ''),
          String(o.orderType ?? 'dineIn'),
          o.tableId ? String(o.tableId) : null,
          o.tableLabel ? String(o.tableLabel) : null,
          JSON.stringify(o.customer ?? {}),
          JSON.stringify(items),
          Number(o.discount ?? 0),
          Number(o.deliveryCharge ?? 0),
          String(o.deliveryInstructions ?? ''),
          o.deliveryStatus ? String(o.deliveryStatus) : null,
          String(o.paymentStatus ?? 'pending'),
          o.paymentMethod ? String(o.paymentMethod) : null,
          o.billId ? String(o.billId) : null,
          o.gstEnabled === true ? 1 : 0,
          String(o.status ?? 'pending'),
          o.cancellationReason ? String(o.cancellationReason) : null,
          String(o.createdAt ?? nowIso),
          nowIso,
        ],
      });
      for (const it of items as Array<Record<string, unknown>>) {
        await tx.execute({
          sql: `INSERT INTO order_items (order_id, product_id, product_name, unit_price, quantity, gst_rate)
                VALUES (?, ?, ?, ?, ?, ?)`,
          args: [
            String(o.id),
            String(it.productId ?? ''),
            String(it.productName ?? ''),
            Number(it.unitPrice ?? 0),
            Number(it.quantity ?? 1),
            Number(it.gstRate ?? 0),
          ],
        });
      }
    }
  };

  await insertOrderBucket('active', snapshot.activeOrders ?? []);
  await insertOrderBucket('delivery', snapshot.deliveryOrders ?? []);
  await insertOrderBucket('cancelled', snapshot.cancelledOrders ?? []);

  for (const b of snapshot.bills ?? []) {
    const payments = Array.isArray(b.payments) ? b.payments : [];
    await tx.execute({
      sql: `INSERT INTO bills (id, bill_number, order_id, order_number, order_type, table_id, table_label, customer_json, items_json, subtotal, discount, tax_amount, cgst_amount, sgst_amount, delivery_charge, delivery_instructions, total, payment_json, payments_json, cashier_name, created_at, status, closure_status, closed_at, closed_by, edit_history_json, is_printed, whatsapp_status, whatsapp_status_note, whatsapp_updated_at, refund_reason, refunded_at, refunded_by, is_sample_record, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        String(b.id),
        String(b.billNumber ?? ''),
        String(b.orderId ?? ''),
        String(b.orderNumber ?? b.billNumber ?? ''),
        String(b.orderType ?? 'dineIn'),
        b.tableId ? String(b.tableId) : null,
        b.tableLabel ? String(b.tableLabel) : null,
        JSON.stringify(b.customer ?? {}),
        JSON.stringify(b.items ?? []),
        Number(b.subtotal ?? 0),
        Number(b.discount ?? 0),
        Number(b.taxAmount ?? 0),
        Number(b.cgstAmount ?? 0),
        Number(b.sgstAmount ?? 0),
        Number(b.deliveryCharge ?? 0),
        String(b.deliveryInstructions ?? ''),
        Number(b.total ?? 0),
        JSON.stringify(b.payment ?? {}),
        JSON.stringify(payments),
        String(b.cashierName ?? 'Staff'),
        String(b.createdAt ?? nowIso),
        String(b.status ?? 'pending'),
        String(b.closureStatus ?? 'open'),
        b.closedAt ? String(b.closedAt) : null,
        b.closedBy ? String(b.closedBy) : null,
        JSON.stringify(b.editHistory ?? []),
        b.isPrinted === true ? 1 : 0,
        String(b.whatsappStatus ?? 'notSent'),
        b.whatsappStatusNote ? String(b.whatsappStatusNote) : null,
        b.whatsappUpdatedAt ? String(b.whatsappUpdatedAt) : null,
        b.refundReason ? String(b.refundReason) : null,
        b.refundedAt ? String(b.refundedAt) : null,
        b.refundedBy ? String(b.refundedBy) : null,
        b.isSampleRecord === true ? 1 : 0,
        nowIso,
      ],
    });

    for (const pm of payments as Array<Record<string, unknown>>) {
      if (!pm?.id) continue;
      await tx.execute({
        sql: `INSERT OR REPLACE INTO payments (id, bill_id, method, amount, status, cash_received, change_returned, reference_id, paid_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        args: [
          String(pm.id),
          String(b.id),
          String(pm.method ?? 'cash'),
          Number(pm.amount ?? 0),
          String(pm.status ?? 'completed'),
          pm.cashReceived != null ? Number(pm.cashReceived) : null,
          pm.changeReturned != null ? Number(pm.changeReturned) : null,
          pm.referenceId ? String(pm.referenceId) : null,
          String(pm.paidAt ?? nowIso),
        ],
      });
    }

    if (b.status === 'refunded') {
      await tx.execute({
        sql: `INSERT OR REPLACE INTO refunds (id, bill_id, amount, reason, refunded_by, refunded_at)
              VALUES (?, ?, ?, ?, ?, ?)`,
        args: [
          `ref-${String(b.id)}`,
          String(b.id),
          Number(b.total ?? 0),
          String(b.refundReason ?? 'Customer refund'),
          String(b.refundedBy ?? 'Manager'),
          String(b.refundedAt ?? nowIso),
        ],
      });
    }
  }

  for (const log of (snapshot.auditLogs ?? []).slice(0, 200)) {
    await tx.execute({
      sql: 'INSERT OR REPLACE INTO audit_logs (id, timestamp, actor_name, actor_role, action, details) VALUES (?, ?, ?, ?, ?, ?)',
      args: [
        String(log.id),
        String(log.timestamp ?? nowIso),
        String(log.actorName ?? 'System'),
        String(log.actorRole ?? 'System'),
        String(log.action ?? ''),
        String(log.details ?? ''),
      ],
    });
  }
}

export async function migrateOnceIfEmpty(
  db: Client,
  localSnapshot: PosSnapshotPayload,
): Promise<{ snapshot: PosSnapshotPayload; migrated: boolean }> {
  const tx = await db.transaction('write');
  try {
    const existing = await readFullSnapshot(tx);
    if (existing !== null) {
      await tx.rollback();
      return { snapshot: existing, migrated: false };
    }
    const nowIso = new Date().toISOString();
    await writeSnapshotInsideTx(tx, localSnapshot, nowIso, true);
    await tx.commit();
    return { snapshot: localSnapshot, migrated: true };
  } catch (err) {
    try {
      await tx.rollback();
    } catch {
      // ignore rollback error
    }
    throw err;
  }
}

function canonicalizeValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(canonicalizeValue);
  }
  if (value !== null && typeof value === 'object') {
    const obj = value as Record<string, unknown>;
    const sorted: Record<string, unknown> = {};
    for (const key of Object.keys(obj).sort()) {
      const v = obj[key];
      if (v !== undefined) {
        sorted[key] = canonicalizeValue(v);
      }
    }
    return sorted;
  }
  return value;
}

export function computeMutationPayloadHash(
  snapshot: PosSnapshotPayload,
  stockDeltas: Record<string, number> = {},
  context?: { businessId?: string; deviceId?: string; mutationType?: string },
): string {
  const canonical = canonicalizeValue({
    businessId: context?.businessId ?? 'parota_co_main',
    deviceId: context?.deviceId ?? 'unknown',
    mutationType: context?.mutationType ?? 'general',
    schemaVersion: snapshot.schemaVersion,
    nextBillSequence: snapshot.nextBillSequence,
    settings: snapshot.settings,
    categories: snapshot.categories,
    products: snapshot.products,
    tables: snapshot.tables,
    customers: snapshot.customers,
    activeOrders: snapshot.activeOrders,
    deliveryOrders: snapshot.deliveryOrders,
    cancelledOrders: snapshot.cancelledOrders,
    bills: snapshot.bills,
    auditLogs: snapshot.auditLogs,
    stockDeltas,
  });
  return crypto
    .createHash('sha256')
    .update(JSON.stringify(canonical))
    .digest('hex');
}

function isMissingSyncMutationsTableError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err);
  return /no such table:\s*sync_mutations/i.test(msg);
}

export async function getMutationStatus(
  db: Client,
  clientMutationId: string,
  businessId = 'parota_co_main',
): Promise<{ committed: boolean; revision?: number; serverRevision: number }> {
  const metaRes = await db.execute(
    'SELECT revision FROM business_settings WHERE id = 1',
  );
  const serverRevision =
    metaRes.rows.length > 0 ? Number(metaRes.rows[0].revision ?? 0) : 0;

  try {
    const mutRes = await db.execute({
      sql: 'SELECT committed_revision FROM sync_mutations WHERE business_id = ? AND client_mutation_id = ?',
      args: [businessId, clientMutationId],
    });
    if (mutRes.rows.length > 0) {
      return {
        committed: true,
        revision: Number(mutRes.rows[0].committed_revision ?? serverRevision),
        serverRevision,
      };
    }
  } catch (err) {
    if (!isMissingSyncMutationsTableError(err)) {
      throw err;
    }
  }

  return { committed: false, serverRevision };
}

export async function commitSnapshotTransactional(
  db: Client,
  nextSnapshot: PosSnapshotPayload,
  expectedBaseRevision: number,
  stockDeltas: Record<string, number> = {},
  options?: {
    clientMutationId?: string;
    deviceId?: string;
    businessId?: string;
    mutationType?: string;
  },
): Promise<CommitResult> {
  const clientMutationId = options?.clientMutationId?.trim() || undefined;
  const deviceId = options?.deviceId?.trim() || 'unknown';
  const businessId = options?.businessId?.trim() || 'parota_co_main';
  const mutationType = options?.mutationType?.trim() || 'general';
  const payloadHash = clientMutationId
    ? computeMutationPayloadHash(nextSnapshot, stockDeltas, {
        businessId,
        deviceId,
        mutationType,
      })
    : '';
  const tx = await db.transaction('write');
  try {
    if (clientMutationId) {
      try {
        const existingMut = await tx.execute({
          sql: 'SELECT committed_revision, payload_hash, device_id FROM sync_mutations WHERE business_id = ? AND client_mutation_id = ?',
          args: [businessId, clientMutationId],
        });
        if (existingMut.rows.length > 0) {
          const committedRev = Number(
            existingMut.rows[0].committed_revision ?? 0,
          );
          const storedHash = String(existingMut.rows[0].payload_hash ?? '');
          const storedDeviceId = String(existingMut.rows[0].device_id ?? '');
          if (storedDeviceId && storedDeviceId !== deviceId) {
            const metaForConflict = await tx.execute(
              'SELECT revision FROM business_settings WHERE id = 1',
            );
            const currentServerRev =
              metaForConflict.rows.length > 0
                ? Number(metaForConflict.rows[0].revision ?? committedRev)
                : committedRev;
            await tx.rollback();
            return {
              ok: false,
              conflict: true,
              revision: currentServerRev,
              clientMutationId,
              error:
                'Idempotency conflict: clientMutationId belongs to a different device.',
            };
          }
          if (storedHash && storedHash !== payloadHash) {
            const metaForConflict = await tx.execute(
              'SELECT revision FROM business_settings WHERE id = 1',
            );
            const currentServerRev =
              metaForConflict.rows.length > 0
                ? Number(metaForConflict.rows[0].revision ?? committedRev)
                : committedRev;
            await tx.rollback();
            return {
              ok: false,
              conflict: true,
              revision: currentServerRev,
              clientMutationId,
              error:
                'Idempotency conflict: clientMutationId was already committed with a different payload.',
            };
          }
          await tx.rollback();
          return {
            ok: true,
            deduplicated: true,
            revision: committedRev,
            clientMutationId,
          };
        }
      } catch (err) {
        if (!isMissingSyncMutationsTableError(err)) {
          throw err;
        }
      }
    }

    const metaRes = await tx.execute(
      'SELECT revision FROM business_settings WHERE id = 1',
    );
    const serverRev =
      metaRes.rows.length > 0 ? Number(metaRes.rows[0].revision ?? 0) : 0;

    if (metaRes.rows.length > 0 && serverRev > expectedBaseRevision) {
      const latest = await readFullSnapshot(tx);
      await tx.rollback();
      return {
        ok: false,
        conflict: true,
        revision: serverRev,
        latestSnapshot: latest ?? undefined,
        error:
          'Another device updated the database simultaneously. Synced latest cloud data — please retry.',
      };
    }

    // Server-side transactional stock validation to prevent concurrent overselling
    for (const [prodId, delta] of Object.entries(stockDeltas)) {
      if (delta <= 0) continue;
      const pRes = await tx.execute({
        sql: 'SELECT name, track_inventory, stock_quantity FROM products WHERE id = ?',
        args: [prodId],
      });
      if (pRes.rows.length > 0) {
        const row = pRes.rows[0];
        const tracked = Number(row.track_inventory ?? 0) === 1;
        const currentStock = Number(row.stock_quantity ?? 0);
        if (tracked && delta > currentStock) {
          const latest = await readFullSnapshot(tx);
          await tx.rollback();
          return {
            ok: false,
            conflict: true,
            revision: serverRev,
            latestSnapshot: latest ?? undefined,
            error: `Insufficient stock for "${String(row.name)}" (${currentStock} left in Turso).`,
          };
        }
      }
    }

    const nowIso = new Date().toISOString();
    await writeSnapshotInsideTx(tx, nextSnapshot, nowIso, false);
    if (clientMutationId) {
      try {
        await tx.execute({
          sql: `INSERT INTO sync_mutations (business_id, client_mutation_id, device_id, payload_hash, expected_base_revision, committed_revision, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'committed', ?)`,
          args: [
            businessId,
            clientMutationId,
            deviceId,
            payloadHash,
            expectedBaseRevision,
            nextSnapshot.revision,
            nowIso,
          ],
        });
      } catch (err) {
        if (!isMissingSyncMutationsTableError(err)) {
          throw err;
        }
      }
    }
    await tx.commit();
    return { ok: true, revision: nextSnapshot.revision, clientMutationId };
  } catch (err) {
    try {
      await tx.rollback();
    } catch {
      // ignore
    }
    return {
      ok: false,
      revision: expectedBaseRevision,
      error: err instanceof Error ? err.message : String(err),
    };
  }
}
