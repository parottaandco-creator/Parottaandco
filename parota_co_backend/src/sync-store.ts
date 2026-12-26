import crypto from 'node:crypto';
import type { Client, InStatement, Transaction } from '@libsql/client';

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
  expenses?: Array<Record<string, unknown>>;
  nextBillSequence: number;
  nextOrderSequence?: number;
}

export interface CommitResult {
  ok: boolean;
  conflict?: boolean;
  deduplicated?: boolean;
  error?: string;
  revision: number;
  clientMutationId?: string;
  billId?: string;
  billNumber?: string;
  provisionalBillNumber?: string;
  numberReassigned?: boolean;
  orderId?: string;
  orderNumber?: string;
  orderNumberReassigned?: boolean;
  latestSnapshot?: PosSnapshotPayload;
}

type SqlExecutor = Client | Transaction;

export interface SyncMetricsHook {
  recordDbQuery: (durationMs: number) => void;
  recordDbError?: () => void;
  recordCacheHit: () => void;
  recordCacheMiss: () => void;
}

interface CachedSnapshotEntry {
  snapshot: PosSnapshotPayload;
  cachedAt: number;
}

const snapshotCache = new Map<string, CachedSnapshotEntry>();
const businessWriteQueues = new Map<string, Promise<unknown>>();
const SNAPSHOT_CACHE_TTL_MS = 30_000;

export function invalidateSnapshotCache(businessId?: string): void {
  if (businessId) {
    snapshotCache.delete(businessId);
  } else {
    snapshotCache.clear();
  }
}

export async function withBusinessLock<T>(
  businessId: string,
  fn: () => Promise<T>,
): Promise<T> {
  const prev = businessWriteQueues.get(businessId) ?? Promise.resolve();
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const chained = prev.then(() => gate);
  businessWriteQueues.set(businessId, chained);
  await prev;
  try {
    return await fn();
  } finally {
    release();
    if (businessWriteQueues.get(businessId) === chained) {
      businessWriteQueues.delete(businessId);
    }
  }
}

async function getTenantMeta(
  exec: SqlExecutor,
  businessId: string,
): Promise<Record<string, unknown> | null> {
  try {
    const tRes = await exec.execute({
      sql: 'SELECT schema_version, revision, next_bill_sequence, next_order_sequence, settings_json FROM tenant_state WHERE business_id = ?',
      args: [businessId],
    });
    if (tRes.rows.length > 0) {
      return tRes.rows[0] as unknown as Record<string, unknown>;
    }
  } catch {
    try {
      const tFallback = await exec.execute({
        sql: 'SELECT schema_version, revision, next_bill_sequence, settings_json FROM tenant_state WHERE business_id = ?',
        args: [businessId],
      });
      if (tFallback.rows.length > 0) {
        return tFallback.rows[0] as unknown as Record<string, unknown>;
      }
    } catch {
      // Fallback if migration 003 has not been applied yet
    }
  }
  if (businessId === 'parota_co_main') {
    const legRes = await exec.execute(
      'SELECT schema_version, revision, next_bill_sequence, settings_json FROM business_settings WHERE id = 1',
    );
    if (legRes.rows.length > 0) {
      return legRes.rows[0] as unknown as Record<string, unknown>;
    }
  }
  return null;
}

export async function getTenantRevision(
  exec: SqlExecutor,
  businessId = 'parota_co_main',
): Promise<number> {
  const cached = snapshotCache.get(businessId);
  if (cached && Date.now() - cached.cachedAt < SNAPSHOT_CACHE_TTL_MS) {
    return cached.snapshot.revision;
  }
  const meta = await getTenantMeta(exec, businessId);
  return meta ? Number(meta.revision ?? 0) : 0;
}

function mapBillRow(r: Record<string, unknown>): Record<string, unknown> {
  return {
    id: r.id,
    billNumber: r.bill_number,
    clientTransactionId: r.client_transaction_id ?? null,
    provisionalBillNumber: r.provisional_bill_number ?? null,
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
  };
}

export async function readBillsPaginated(
  exec: SqlExecutor,
  businessId = 'parota_co_main',
  page = 1,
  limit = 50,
): Promise<{
  bills: Array<Record<string, unknown>>;
  page: number;
  limit: number;
  total: number;
  totalPages: number;
}> {
  const safePage = Math.max(1, Math.floor(page));
  const safeLimit = Math.min(200, Math.max(1, Math.floor(limit)));
  const offset = (safePage - 1) * safeLimit;
  const [countRes, rowsRes] = await Promise.all([
    exec.execute({
      sql: 'SELECT COUNT(*) AS total FROM bills WHERE business_id = ?',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM bills WHERE business_id = ? ORDER BY created_at DESC LIMIT ? OFFSET ?',
      args: [businessId, safeLimit, offset],
    }),
  ]);
  const total = Number(countRes.rows[0]?.total ?? 0);
  return {
    bills: rowsRes.rows.map((r) =>
      mapBillRow(r as unknown as Record<string, unknown>),
    ),
    page: safePage,
    limit: safeLimit,
    total,
    totalPages: Math.max(1, Math.ceil(total / safeLimit)),
  };
}

export async function readFullSnapshot(
  exec: SqlExecutor,
  businessId = 'parota_co_main',
  options?: { useCache?: boolean; metrics?: SyncMetricsHook },
): Promise<PosSnapshotPayload | null> {
  const useCache = options?.useCache !== false;
  if (useCache) {
    const cached = snapshotCache.get(businessId);
    if (cached && Date.now() - cached.cachedAt < SNAPSHOT_CACHE_TTL_MS) {
      options?.metrics?.recordCacheHit();
      return cached.snapshot;
    }
    options?.metrics?.recordCacheMiss();
  }

  const startedAt = Date.now();
  const meta = await getTenantMeta(exec, businessId);
  if (!meta) return null;

  const [
    catRes,
    prodRes,
    tblRes,
    custRes,
    ordRes,
    billRes,
    logRes,
    expRes,
  ] = await Promise.all([
    exec.execute({
      sql: 'SELECT * FROM categories WHERE business_id = ? ORDER BY sort_order ASC, name ASC',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM products WHERE business_id = ? ORDER BY name ASC',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM restaurant_tables WHERE business_id = ? ORDER BY label ASC',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM customers WHERE business_id = ? ORDER BY updated_at DESC',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM orders WHERE business_id = ? ORDER BY created_at DESC',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM bills WHERE business_id = ? ORDER BY created_at DESC',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM audit_logs WHERE business_id = ? ORDER BY timestamp DESC LIMIT 200',
      args: [businessId],
    }),
    exec.execute({
      sql: 'SELECT * FROM expenses WHERE business_id = ? ORDER BY expense_date DESC, created_at DESC',
      args: [businessId],
    }),
  ]);
  options?.metrics?.recordDbQuery(Date.now() - startedAt);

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
    nextOrderSequence: Number(meta.next_order_sequence ?? 1),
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
    bills: billRes.rows.map((r) =>
      mapBillRow(r as unknown as Record<string, unknown>),
    ),
    auditLogs: logRes.rows.map((r) => ({
      id: r.id,
      timestamp: String(r.timestamp),
      actorName: String(r.actor_name),
      actorRole: String(r.actor_role),
      action: String(r.action),
      details: String(r.details),
    })),
    expenses: expRes.rows.map((r) => ({
      id: r.id,
      businessId: String(r.business_id ?? businessId),
      title: String(r.title ?? ''),
      category: String(r.category ?? 'Other'),
      amount: Number(r.amount ?? 0),
      expenseDate: String(r.expense_date),
      paymentMethod: String(r.payment_method ?? 'cash'),
      notes: String(r.notes ?? ''),
      clientMutationId: r.client_mutation_id ? String(r.client_mutation_id) : null,
      createdAt: String(r.created_at),
      updatedAt: String(r.updated_at),
    })),
  };
}

export async function readFullSnapshotAndCache(
  exec: SqlExecutor,
  businessId = 'parota_co_main',
  options?: { useCache?: boolean; metrics?: SyncMetricsHook },
): Promise<PosSnapshotPayload | null> {
  const snap = await readFullSnapshot(exec, businessId, options);
  if (snap && options?.useCache !== false) {
    snapshotCache.set(businessId, { snapshot: snap, cachedAt: Date.now() });
  }
  return snap;
}

function buildPruneMissingRowsStmt(
  table: string,
  businessId: string,
  keepIds: string[],
): InStatement {
  if (keepIds.length === 0) {
    return {
      sql: `DELETE FROM ${table} WHERE business_id = ?`,
      args: [businessId],
    };
  }
  const placeholders = keepIds.map(() => '?').join(',');
  return {
    sql: `DELETE FROM ${table} WHERE business_id = ? AND id NOT IN (${placeholders})`,
    args: [businessId, ...keepIds],
  };
}

async function executeBatchedStatements(
  tx: Transaction,
  stmts: InStatement[],
  chunkSize = 250,
): Promise<void> {
  for (let i = 0; i < stmts.length; i += chunkSize) {
    await tx.batch(stmts.slice(i, i + chunkSize));
  }
}

async function writeSnapshotInsideTx(
  tx: Transaction,
  snapshot: PosSnapshotPayload,
  nowIso: string,
  markMigrated: boolean,
  businessId = 'parota_co_main',
): Promise<void> {
  const stmts: InStatement[] = [];

  stmts.push({
    sql: `INSERT OR IGNORE INTO businesses (id, name, created_at) VALUES (?, ?, ?)`,
    args: [
      businessId,
      String((snapshot.settings as Record<string, unknown>)?.restaurantName ?? businessId),
      nowIso,
    ],
  });

  stmts.push({
    sql: `INSERT INTO tenant_state (business_id, schema_version, revision, next_bill_sequence, next_order_sequence, settings_json, migrated_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(business_id) DO UPDATE SET
            schema_version = excluded.schema_version,
            revision = excluded.revision,
            next_bill_sequence = excluded.next_bill_sequence,
            next_order_sequence = excluded.next_order_sequence,
            settings_json = excluded.settings_json,
            migrated_at = COALESCE(tenant_state.migrated_at, excluded.migrated_at),
            updated_at = excluded.updated_at`,
    args: [
      businessId,
      snapshot.schemaVersion ?? 3,
      snapshot.revision,
      snapshot.nextBillSequence ?? 1001,
      snapshot.nextOrderSequence ?? 1,
      JSON.stringify(snapshot.settings ?? {}),
      markMigrated ? nowIso : null,
      nowIso,
    ],
  });

  if (businessId === 'parota_co_main') {
    stmts.push({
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
  }

  // Differential upserts + targeted pruning scoped strictly by business_id.
  // Insert/upsert categories first, then products; prune products BEFORE
  // categories so ON DELETE RESTRICT on products.category_id never triggers.
  const catIds: string[] = [];
  for (const c of snapshot.categories ?? []) {
    const id = String(c.id);
    catIds.push(id);
    stmts.push({
      sql: `INSERT INTO categories (id, business_id, name, icon_key, sort_order, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              business_id = excluded.business_id,
              name = excluded.name,
              icon_key = excluded.icon_key,
              sort_order = excluded.sort_order,
              updated_at = excluded.updated_at`,
      args: [
        id,
        businessId,
        String(c.name ?? ''),
        String(c.iconKey ?? 'restaurant'),
        Number(c.sortOrder ?? 0),
        nowIso,
      ],
    });
  }

  const prodIds: string[] = [];
  for (const p of snapshot.products ?? []) {
    const id = String(p.id);
    prodIds.push(id);
    stmts.push({
      sql: `INSERT INTO products (id, business_id, name, category_id, price, is_available, is_veg, icon_key, gst_rate, track_inventory, stock_quantity, low_stock_threshold, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              business_id = excluded.business_id,
              name = excluded.name,
              category_id = excluded.category_id,
              price = excluded.price,
              is_available = excluded.is_available,
              is_veg = excluded.is_veg,
              icon_key = excluded.icon_key,
              gst_rate = excluded.gst_rate,
              track_inventory = excluded.track_inventory,
              stock_quantity = excluded.stock_quantity,
              low_stock_threshold = excluded.low_stock_threshold,
              updated_at = excluded.updated_at`,
      args: [
        id,
        businessId,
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
  stmts.push(buildPruneMissingRowsStmt('products', businessId, prodIds));
  stmts.push(buildPruneMissingRowsStmt('categories', businessId, catIds));

  const tableIds: string[] = [];
  for (const t of snapshot.tables ?? []) {
    const id = String(t.id);
    tableIds.push(id);
    stmts.push({
      sql: `INSERT INTO restaurant_tables (id, business_id, label, seats, status, active_order_id, note, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              business_id = excluded.business_id,
              label = excluded.label,
              seats = excluded.seats,
              status = excluded.status,
              active_order_id = excluded.active_order_id,
              note = excluded.note,
              updated_at = excluded.updated_at`,
      args: [
        id,
        businessId,
        String(t.label ?? ''),
        Number(t.seats ?? 4),
        String(t.status ?? 'available'),
        t.activeOrderId ? String(t.activeOrderId) : null,
        String(t.note ?? ''),
        nowIso,
      ],
    });
  }
  stmts.push(buildPruneMissingRowsStmt('restaurant_tables', businessId, tableIds));

  const custIds: string[] = [];
  for (const c of snapshot.customers ?? []) {
    const cid = String(c.id || c.phone || '');
    if (!cid) continue;
    custIds.push(cid);
    stmts.push({
      sql: `INSERT INTO customers (id, business_id, name, phone, house_no, street_area, address_line, landmark, instructions, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              business_id = excluded.business_id,
              name = excluded.name,
              phone = excluded.phone,
              house_no = excluded.house_no,
              street_area = excluded.street_area,
              address_line = excluded.address_line,
              landmark = excluded.landmark,
              instructions = excluded.instructions,
              updated_at = excluded.updated_at`,
      args: [
        cid,
        businessId,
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
  stmts.push(buildPruneMissingRowsStmt('customers', businessId, custIds));

  const orderIds: string[] = [];
  const pushOrderBucket = (
    bucket: 'active' | 'delivery' | 'cancelled',
    list: Array<Record<string, unknown>>,
  ) => {
    for (const o of list ?? []) {
      const oid = String(o.id);
      orderIds.push(oid);
      const items = Array.isArray(o.items) ? o.items : [];
      stmts.push({
        sql: `INSERT INTO orders (id, business_id, bucket, order_number, order_type, table_id, table_label, customer_json, items_json, discount, delivery_charge, delivery_instructions, delivery_status, payment_status, payment_method, bill_id, gst_enabled, status, cancellation_reason, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT(id) DO UPDATE SET
                business_id = excluded.business_id,
                bucket = excluded.bucket,
                order_number = excluded.order_number,
                order_type = excluded.order_type,
                table_id = excluded.table_id,
                table_label = excluded.table_label,
                customer_json = excluded.customer_json,
                items_json = excluded.items_json,
                discount = excluded.discount,
                delivery_charge = excluded.delivery_charge,
                delivery_instructions = excluded.delivery_instructions,
                delivery_status = excluded.delivery_status,
                payment_status = excluded.payment_status,
                payment_method = excluded.payment_method,
                bill_id = excluded.bill_id,
                gst_enabled = excluded.gst_enabled,
                status = excluded.status,
                cancellation_reason = excluded.cancellation_reason,
                updated_at = excluded.updated_at`,
        args: [
          oid,
          businessId,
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
      stmts.push({
        sql: 'DELETE FROM order_items WHERE order_id = ?',
        args: [oid],
      });
      for (const it of items as Array<Record<string, unknown>>) {
        stmts.push({
          sql: `INSERT INTO order_items (order_id, product_id, product_name, unit_price, quantity, gst_rate)
                VALUES (?, ?, ?, ?, ?, ?)`,
          args: [
            oid,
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

  pushOrderBucket('active', snapshot.activeOrders ?? []);
  pushOrderBucket('delivery', snapshot.deliveryOrders ?? []);
  pushOrderBucket('cancelled', snapshot.cancelledOrders ?? []);
  stmts.push({
    sql: `DELETE FROM order_items WHERE order_id IN (SELECT id FROM orders WHERE business_id = ?${
      orderIds.length > 0
        ? ` AND id NOT IN (${orderIds.map(() => '?').join(',')})`
        : ''
    })`,
    args: [businessId, ...orderIds],
  });
  stmts.push(buildPruneMissingRowsStmt('orders', businessId, orderIds));

  const billIds: string[] = [];
  for (const b of snapshot.bills ?? []) {
    const bid = String(b.id);
    billIds.push(bid);
    const payments = Array.isArray(b.payments) ? b.payments : [];
    const singlePayment =
      b.payment && typeof b.payment === 'object'
        ? (b.payment as Record<string, unknown>)
        : null;
    const paymentRowsToSync =
      payments.length > 0
        ? (payments as Array<Record<string, unknown>>)
        : singlePayment?.id
          ? [singlePayment]
          : [];
    stmts.push({
      sql: `INSERT INTO bills (id, business_id, bill_number, order_id, order_number, order_type, table_id, table_label, customer_json, items_json, subtotal, discount, tax_amount, cgst_amount, sgst_amount, delivery_charge, delivery_instructions, total, payment_json, payments_json, cashier_name, created_at, status, closure_status, closed_at, closed_by, edit_history_json, is_printed, whatsapp_status, whatsapp_status_note, whatsapp_updated_at, refund_reason, refunded_at, refunded_by, is_sample_record, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              business_id = excluded.business_id,
              bill_number = excluded.bill_number,
              order_id = excluded.order_id,
              order_number = excluded.order_number,
              order_type = excluded.order_type,
              table_id = excluded.table_id,
              table_label = excluded.table_label,
              customer_json = excluded.customer_json,
              items_json = excluded.items_json,
              subtotal = excluded.subtotal,
              discount = excluded.discount,
              tax_amount = excluded.tax_amount,
              cgst_amount = excluded.cgst_amount,
              sgst_amount = excluded.sgst_amount,
              delivery_charge = excluded.delivery_charge,
              delivery_instructions = excluded.delivery_instructions,
              total = excluded.total,
              payment_json = excluded.payment_json,
              payments_json = excluded.payments_json,
              cashier_name = excluded.cashier_name,
              status = excluded.status,
              closure_status = excluded.closure_status,
              closed_at = excluded.closed_at,
              closed_by = excluded.closed_by,
              edit_history_json = excluded.edit_history_json,
              is_printed = excluded.is_printed,
              whatsapp_status = excluded.whatsapp_status,
              whatsapp_status_note = excluded.whatsapp_status_note,
              whatsapp_updated_at = excluded.whatsapp_updated_at,
              refund_reason = excluded.refund_reason,
              refunded_at = excluded.refunded_at,
              refunded_by = excluded.refunded_by,
              is_sample_record = excluded.is_sample_record,
              updated_at = excluded.updated_at`,
      args: [
        bid,
        businessId,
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

    for (const pm of paymentRowsToSync) {
      if (!pm?.id) continue;
      stmts.push({
        sql: `INSERT OR REPLACE INTO payments (id, business_id, bill_id, method, amount, status, cash_received, change_returned, reference_id, paid_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        args: [
          String(pm.id),
          businessId,
          bid,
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
      stmts.push({
        sql: `INSERT OR REPLACE INTO refunds (id, business_id, bill_id, amount, reason, refunded_by, refunded_at)
              VALUES (?, ?, ?, ?, ?, ?, ?)`,
        args: [
          `ref-${bid}`,
          businessId,
          bid,
          Number(b.total ?? 0),
          String(b.refundReason ?? 'Customer refund'),
          String(b.refundedBy ?? 'Manager'),
          String(b.refundedAt ?? nowIso),
        ],
      });
    }
  }
  stmts.push(buildPruneMissingRowsStmt('bills', businessId, billIds));

  const auditIds: string[] = [];
  for (const log of (snapshot.auditLogs ?? []).slice(0, 200)) {
    const lid = String(log.id);
    auditIds.push(lid);
    stmts.push({
      sql: 'INSERT OR REPLACE INTO audit_logs (id, business_id, timestamp, actor_name, actor_role, action, details) VALUES (?, ?, ?, ?, ?, ?, ?)',
      args: [
        lid,
        businessId,
        String(log.timestamp ?? nowIso),
        String(log.actorName ?? 'System'),
        String(log.actorRole ?? 'System'),
        String(log.action ?? ''),
        String(log.details ?? ''),
      ],
    });
  }
  stmts.push(buildPruneMissingRowsStmt('audit_logs', businessId, auditIds));

  const expenseIds: string[] = [];
  for (const exp of snapshot.expenses ?? []) {
    const eid = String(exp.id);
    expenseIds.push(eid);
    stmts.push({
      sql: `INSERT INTO expenses (id, business_id, title, category, amount, expense_date, payment_method, notes, client_mutation_id, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              business_id = excluded.business_id,
              title = excluded.title,
              category = excluded.category,
              amount = excluded.amount,
              expense_date = excluded.expense_date,
              payment_method = excluded.payment_method,
              notes = excluded.notes,
              client_mutation_id = COALESCE(excluded.client_mutation_id, expenses.client_mutation_id),
              updated_at = excluded.updated_at`,
      args: [
        eid,
        businessId,
        String(exp.title ?? ''),
        String(exp.category ?? 'Other'),
        Number(exp.amount ?? 0),
        String(exp.expenseDate ?? nowIso),
        String(exp.paymentMethod ?? 'cash'),
        String(exp.notes ?? ''),
        exp.clientMutationId ? String(exp.clientMutationId) : null,
        String(exp.createdAt ?? nowIso),
        String(exp.updatedAt ?? nowIso),
      ],
    });
  }
  stmts.push(buildPruneMissingRowsStmt('expenses', businessId, expenseIds));

  await executeBatchedStatements(tx, stmts);
}

export async function migrateOnceIfEmpty(
  db: Client,
  localSnapshot: PosSnapshotPayload,
  businessId = 'parota_co_main',
): Promise<{ snapshot: PosSnapshotPayload; migrated: boolean }> {
  return withBusinessLock(businessId, async () => {
    const tx = await db.transaction('write');
    try {
      const existing = await readFullSnapshot(tx, businessId, { useCache: false });
      if (existing !== null) {
        await tx.rollback();
        snapshotCache.set(businessId, {
          snapshot: existing,
          cachedAt: Date.now(),
        });
        return { snapshot: existing, migrated: false };
      }
      const nowIso = new Date().toISOString();
      await writeSnapshotInsideTx(tx, localSnapshot, nowIso, true, businessId);
      await tx.commit();
      snapshotCache.set(businessId, {
        snapshot: localSnapshot,
        cachedAt: Date.now(),
      });
      return { snapshot: localSnapshot, migrated: true };
    } catch (err) {
      try {
        await tx.rollback();
      } catch {
        // ignore rollback error
      }
      throw err;
    }
  });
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
    expenses: snapshot.expenses ?? [],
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
  const serverRevision = await getTenantRevision(db, businessId);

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
    metrics?: SyncMetricsHook;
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

  return withBusinessLock(businessId, async () => {
    const startedAt = Date.now();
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
              const metaForConflict = await getTenantMeta(tx, businessId);
              const currentServerRev = metaForConflict
                ? Number(metaForConflict.revision ?? committedRev)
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
              const metaForConflict = await getTenantMeta(tx, businessId);
              const currentServerRev = metaForConflict
                ? Number(metaForConflict.revision ?? committedRev)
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

      const metaRow = await getTenantMeta(tx, businessId);
      const serverRev = metaRow ? Number(metaRow.revision ?? 0) : 0;

      if (metaRow !== null && serverRev > expectedBaseRevision) {
        const latest = await readFullSnapshot(tx, businessId, {
          useCache: false,
        });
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
          sql: 'SELECT name, track_inventory, stock_quantity FROM products WHERE id = ? AND business_id = ?',
          args: [prodId, businessId],
        });
        if (pRes.rows.length > 0) {
          const row = pRes.rows[0];
          const tracked = Number(row.track_inventory ?? 0) === 1;
          const currentStock = Number(row.stock_quantity ?? 0);
          if (tracked && delta > currentStock) {
            const latest = await readFullSnapshot(tx, businessId, {
              useCache: false,
            });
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
      await writeSnapshotInsideTx(tx, nextSnapshot, nowIso, false, businessId);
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
      options?.metrics?.recordDbQuery(Date.now() - startedAt);
      snapshotCache.set(businessId, {
        snapshot: nextSnapshot,
        cachedAt: Date.now(),
      });
      return { ok: true, revision: nextSnapshot.revision, clientMutationId };
    } catch (err) {
      options?.metrics?.recordDbError?.();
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
  });
}

export interface EntityCommitPayload {
  bill?: Record<string, unknown>;
  order?: Record<string, unknown>;
  orderBucket?: 'active' | 'delivery' | 'cancelled';
  removeOrderId?: string;
  customer?: Record<string, unknown>;
  category?: Record<string, unknown>;
  removeCategoryId?: string;
  product?: Record<string, unknown>;
  removeProductId?: string;
  expense?: Record<string, unknown>;
  removeExpenseId?: string;
  tableUpdate?: {
    id: string;
    status: string;
    activeOrderId?: string | null;
  };
  stockDeltas?: Record<string, number>;
  auditLog?: Record<string, unknown>;
  incrementBillSequence?: boolean;
}

/**
 * Commits an independent billing/order/inventory mutation at entity granularity.
 * Eliminates global revision 409 conflicts between concurrent devices while
 * enforcing atomic SQL stock deduction and idempotency via sync_mutations.
 */
export async function commitEntityBillingTransactional(
  db: Client,
  payload: EntityCommitPayload,
  options?: {
    clientMutationId?: string;
    deviceId?: string;
    businessId?: string;
    mutationType?: string;
    metrics?: SyncMetricsHook;
  },
): Promise<CommitResult> {
  const clientMutationId = options?.clientMutationId?.trim() || undefined;
  const deviceId = options?.deviceId?.trim() || 'unknown';
  const businessId = options?.businessId?.trim() || 'parota_co_main';
  const mutationType = options?.mutationType?.trim() || 'entity_bill';
  const stockDeltas = payload.stockDeltas ?? {};

  const payloadHash = clientMutationId
    ? crypto
        .createHash('sha256')
        .update(
          JSON.stringify(
            canonicalizeValue({
              businessId,
              deviceId,
              mutationType,
              payload,
            }),
          ),
        )
        .digest('hex')
    : '';

  return withBusinessLock(businessId, async () => {
    const startedAt = Date.now();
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
              const metaRow = await getTenantMeta(tx, businessId);
              const currentRev = metaRow
                ? Number(metaRow.revision ?? committedRev)
                : committedRev;
              await tx.rollback();
              return {
                ok: false,
                conflict: true,
                revision: currentRev,
                clientMutationId,
                error:
                  'Idempotency conflict: clientMutationId belongs to a different device.',
              };
            }
            if (storedHash && storedHash !== payloadHash) {
              const metaRow = await getTenantMeta(tx, businessId);
              const currentRev = metaRow
                ? Number(metaRow.revision ?? committedRev)
                : committedRev;
              await tx.rollback();
              return {
                ok: false,
                conflict: true,
                revision: currentRev,
                clientMutationId,
                error:
                  'Idempotency conflict: clientMutationId was already committed with a different payload.',
              };
            }
            let dedupBillNumber: string | undefined;
            let dedupProvisional: string | undefined;
            const dedupBillId = payload.bill ? String(payload.bill.id) : undefined;
            if (dedupBillId) {
              const bRes = await tx.execute({
                sql: 'SELECT bill_number, provisional_bill_number FROM bills WHERE business_id = ? AND id = ? LIMIT 1',
                args: [businessId, dedupBillId],
              });
              if (bRes.rows.length > 0) {
                dedupBillNumber = String(bRes.rows[0].bill_number);
                dedupProvisional = bRes.rows[0].provisional_bill_number
                  ? String(bRes.rows[0].provisional_bill_number)
                  : undefined;
              }
            }
            let dedupOrderNumber: string | undefined;
            const dedupOrderId = payload.order ? String(payload.order.id) : undefined;
            if (dedupOrderId) {
              const oRes = await tx.execute({
                sql: 'SELECT order_number FROM orders WHERE business_id = ? AND id = ? LIMIT 1',
                args: [businessId, dedupOrderId],
              });
              if (oRes.rows.length > 0) {
                dedupOrderNumber = String(oRes.rows[0].order_number);
              }
            }
            await tx.rollback();
            return {
              ok: true,
              deduplicated: true,
              revision: committedRev,
              clientMutationId,
              billId: dedupBillId,
              billNumber: dedupBillNumber,
              provisionalBillNumber: dedupProvisional,
              orderId: dedupOrderId,
              orderNumber: dedupOrderNumber,
            };
          }
        } catch (err) {
          if (!isMissingSyncMutationsTableError(err)) {
            throw err;
          }
        }
      }

      const nowIso = new Date().toISOString();
      const tailStmts: InStatement[] = [];
      const metaRow = await getTenantMeta(tx, businessId);
      const currentRev = metaRow ? Number(metaRow.revision ?? 0) : 0;
      const currentSeq = metaRow ? Number(metaRow.next_bill_sequence ?? 1001) : 1001;
      let currentOrderSeq = metaRow ? Number(metaRow.next_order_sequence ?? 1) : 1;
      let committedOrderId: string | undefined;
      let committedOrderNumber: string | undefined;
      let orderNumberReassigned = false;

      // Atomic SQL inventory deduction / restoration (prevents overselling under concurrency)
      for (const [prodId, delta] of Object.entries(stockDeltas)) {
        if (!delta) continue;
        if (delta > 0) {
          const upd = await tx.execute({
            sql: `UPDATE products
                  SET stock_quantity = stock_quantity - ?, updated_at = ?
                  WHERE id = ? AND business_id = ? AND (track_inventory = 0 OR stock_quantity >= ?)`,
            args: [delta, nowIso, prodId, businessId, delta],
          });
          if (upd.rowsAffected === 0) {
            const pRes = await tx.execute({
              sql: 'SELECT name, track_inventory, stock_quantity FROM products WHERE id = ? AND business_id = ?',
              args: [prodId, businessId],
            });
            if (pRes.rows.length > 0) {
              const row = pRes.rows[0];
              const latest = await readFullSnapshot(tx, businessId, {
                useCache: false,
              });
              await tx.rollback();
              return {
                ok: false,
                conflict: true,
                revision: currentRev,
                latestSnapshot: latest ?? undefined,
                error: `Insufficient stock for "${String(row.name)}" (${Number(row.stock_quantity ?? 0)} left in Turso).`,
              };
            }
          }
        } else {
          const restore = Math.abs(delta);
          tailStmts.push({
            sql: `UPDATE products
                  SET stock_quantity = stock_quantity + ?, updated_at = ?
                  WHERE id = ? AND business_id = ?`,
            args: [restore, nowIso, prodId, businessId],
          });
        }
      }

      if (payload.customer) {
        const c = payload.customer;
        const cid = String(c.id || c.phone || '');
        if (cid) {
          await tx.execute({
            sql: `INSERT INTO customers (id, business_id, name, phone, house_no, street_area, address_line, landmark, instructions, updated_at)
                  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                  ON CONFLICT(id) DO UPDATE SET
                    business_id = excluded.business_id,
                    name = excluded.name,
                    phone = excluded.phone,
                    house_no = excluded.house_no,
                    street_area = excluded.street_area,
                    address_line = excluded.address_line,
                    landmark = excluded.landmark,
                    instructions = excluded.instructions,
                    updated_at = excluded.updated_at`,
            args: [
              cid,
              businessId,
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
      }

      if (payload.removeOrderId) {
        tailStmts.push(
          {
            sql: 'DELETE FROM order_items WHERE order_id = ?',
            args: [payload.removeOrderId],
          },
          {
            sql: 'DELETE FROM orders WHERE id = ? AND business_id = ?',
            args: [payload.removeOrderId, businessId],
          },
        );
      }

      if (payload.order) {
        const o = payload.order;
        const oid = String(o.id);
        const bucket = payload.orderBucket ?? 'active';
        const items = Array.isArray(o.items) ? o.items : [];
        let finalOrderNumber = String(o.orderNumber ?? '').trim();

        const existingOrdRes = await tx.execute({
          sql: 'SELECT order_number FROM orders WHERE business_id = ? AND id = ? LIMIT 1',
          args: [businessId, oid],
        });
        if (existingOrdRes.rows.length > 0) {
          finalOrderNumber = String(existingOrdRes.rows[0].order_number ?? finalOrderNumber);
        } else {
          const isProvisionalOrder =
            /^#?PROV-/i.test(finalOrderNumber) || finalOrderNumber.length === 0;
          let ordCollision = false;
          if (!isProvisionalOrder) {
            const colOrd = await tx.execute({
              sql: 'SELECT id FROM orders WHERE business_id = ? AND order_number = ? LIMIT 1',
              args: [businessId, finalOrderNumber],
            });
            ordCollision = colOrd.rows.length > 0;
          }
          if (isProvisionalOrder || ordCollision) {
            let seqCursor = Math.max(currentOrderSeq, 1);
            let candidate = `#CQ-${String(seqCursor).padStart(4, '0')}`;
            for (let guard = 0; guard < 1000; guard++) {
              const chk = await tx.execute({
                sql: 'SELECT 1 FROM orders WHERE business_id = ? AND order_number = ? LIMIT 1',
                args: [businessId, candidate],
              });
              if (chk.rows.length === 0) break;
              seqCursor++;
              candidate = `#CQ-${String(seqCursor).padStart(4, '0')}`;
            }
            finalOrderNumber = candidate;
            orderNumberReassigned = true;
            currentOrderSeq = seqCursor + 1;
          } else {
            const m = finalOrderNumber.match(/^#CQ-(\d+)$/);
            if (m) {
              const parsed = Number(m[1]);
              if (Number.isFinite(parsed) && parsed >= currentOrderSeq) {
                currentOrderSeq = parsed + 1;
              }
            }
          }
        }
        committedOrderId = oid;
        committedOrderNumber = finalOrderNumber;

        tailStmts.push({
          sql: `INSERT INTO orders (id, business_id, bucket, order_number, order_type, table_id, table_label, customer_json, items_json, discount, delivery_charge, delivery_instructions, delivery_status, payment_status, payment_method, bill_id, gst_enabled, status, cancellation_reason, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  business_id = excluded.business_id,
                  bucket = excluded.bucket,
                  order_number = orders.order_number,
                  order_type = excluded.order_type,
                  table_id = excluded.table_id,
                  table_label = excluded.table_label,
                  customer_json = excluded.customer_json,
                  items_json = excluded.items_json,
                  discount = excluded.discount,
                  delivery_charge = excluded.delivery_charge,
                  delivery_instructions = excluded.delivery_instructions,
                  delivery_status = excluded.delivery_status,
                  payment_status = excluded.payment_status,
                  payment_method = excluded.payment_method,
                  bill_id = excluded.bill_id,
                  gst_enabled = excluded.gst_enabled,
                  status = excluded.status,
                  cancellation_reason = excluded.cancellation_reason,
                  updated_at = excluded.updated_at`,
          args: [
            oid,
            businessId,
            bucket,
            finalOrderNumber,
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
        tailStmts.push({
          sql: 'DELETE FROM order_items WHERE order_id = ?',
          args: [oid],
        });
        for (const it of items as Array<Record<string, unknown>>) {
          tailStmts.push({
            sql: `INSERT INTO order_items (order_id, product_id, product_name, unit_price, quantity, gst_rate)
                  VALUES (?, ?, ?, ?, ?, ?)`,
            args: [
              oid,
              String(it.productId ?? ''),
              String(it.productName ?? ''),
              Number(it.unitPrice ?? 0),
              Number(it.quantity ?? 1),
              Number(it.gstRate ?? 0),
            ],
          });
        }
      }

      if (payload.removeProductId) {
        await tx.execute({
          sql: 'DELETE FROM products WHERE id = ? AND business_id = ?',
          args: [payload.removeProductId, businessId],
        });
      }

      if (payload.removeExpenseId) {
        await tx.execute({
          sql: 'DELETE FROM expenses WHERE id = ? AND business_id = ?',
          args: [payload.removeExpenseId, businessId],
        });
      }

      if (payload.expense) {
        const exp = payload.expense;
        const expId = String(exp.id ?? '').trim();
        const title = String(exp.title ?? '').trim();
        const category = String(exp.category ?? 'Other').trim() || 'Other';
        const amount = Number(exp.amount ?? 0);
        const paymentMethod = String(exp.paymentMethod ?? 'cash').trim().toLowerCase();
        if (!expId || !title || !Number.isFinite(amount) || amount <= 0 || !['cash', 'upi'].includes(paymentMethod)) {
          await tx.rollback();
          return {
            ok: false,
            revision: currentRev,
            error: 'Invalid expense payload.',
          };
        }
        await tx.execute({
          sql: `INSERT INTO expenses (id, business_id, title, category, amount, expense_date, payment_method, notes, client_mutation_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  business_id = excluded.business_id,
                  title = excluded.title,
                  category = excluded.category,
                  amount = excluded.amount,
                  expense_date = excluded.expense_date,
                  payment_method = excluded.payment_method,
                  notes = excluded.notes,
                  client_mutation_id = COALESCE(excluded.client_mutation_id, expenses.client_mutation_id),
                  updated_at = excluded.updated_at`,
          args: [
            expId,
            businessId,
            title,
            category,
            Number(amount.toFixed(2)),
            String(exp.expenseDate ?? nowIso),
            paymentMethod,
            String(exp.notes ?? ''),
            clientMutationId ?? (exp.clientMutationId ? String(exp.clientMutationId) : null),
            String(exp.createdAt ?? nowIso),
            String(exp.updatedAt ?? nowIso),
          ],
        });
      }

      if (payload.removeCategoryId) {
        const remainingChildren = await tx.execute({
          sql: 'SELECT id FROM products WHERE business_id = ? AND category_id = ? LIMIT 1',
          args: [businessId, payload.removeCategoryId],
        });
        if (remainingChildren.rows.length > 0) {
          await tx.rollback();
          const latest = await readFullSnapshot(db, businessId, {
            useCache: false,
          });
          return {
            ok: false,
            conflict: true,
            revision: currentRev,
            latestSnapshot: latest ?? undefined,
            error:
              'Category still has products. Remove or reassign products first.',
          };
        }
        await tx.execute({
          sql: 'DELETE FROM categories WHERE id = ? AND business_id = ?',
          args: [payload.removeCategoryId, businessId],
        });
      }

      if (payload.category) {
        const c = payload.category;
        await tx.execute({
          sql: `INSERT INTO categories (id, business_id, name, icon_key, sort_order, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  business_id = excluded.business_id,
                  name = excluded.name,
                  icon_key = excluded.icon_key,
                  sort_order = excluded.sort_order,
                  updated_at = excluded.updated_at`,
          args: [
            String(c.id),
            businessId,
            String(c.name ?? ''),
            String(c.iconKey ?? 'restaurant'),
            Number(c.sortOrder ?? 0),
            nowIso,
          ],
        });
      }

      if (payload.product) {
        const p = payload.product;
        const catId = String(p.categoryId ?? '');
        const catExists = await tx.execute({
          sql: 'SELECT 1 FROM categories WHERE id = ? AND business_id = ? LIMIT 1',
          args: [catId, businessId],
        });
        if (catExists.rows.length === 0) {
          await tx.rollback();
          const latest = await readFullSnapshot(db, businessId, {
            useCache: false,
          });
          return {
            ok: false,
            conflict: true,
            revision: currentRev,
            latestSnapshot: latest ?? undefined,
            error:
              'Referenced category does not exist in cloud. Syncing latest catalogue.',
          };
        }
        await tx.execute({
          sql: `INSERT INTO products (id, business_id, name, category_id, price, is_available, is_veg, icon_key, gst_rate, track_inventory, stock_quantity, low_stock_threshold, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  business_id = excluded.business_id,
                  name = excluded.name,
                  category_id = excluded.category_id,
                  price = excluded.price,
                  is_available = excluded.is_available,
                  is_veg = excluded.is_veg,
                  icon_key = excluded.icon_key,
                  gst_rate = excluded.gst_rate,
                  track_inventory = excluded.track_inventory,
                  stock_quantity = excluded.stock_quantity,
                  low_stock_threshold = excluded.low_stock_threshold,
                  updated_at = excluded.updated_at`,
          args: [
            String(p.id),
            businessId,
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

      if (payload.tableUpdate) {
        const tu = payload.tableUpdate;
        await tx.execute({
          sql: `UPDATE restaurant_tables
                SET status = ?, active_order_id = ?, updated_at = ?
                WHERE id = ? AND business_id = ?`,
          args: [
            tu.status,
            tu.activeOrderId ?? null,
            nowIso,
            tu.id,
            businessId,
          ],
        });
      }

      let committedBillId: string | undefined;
      let committedBillNumber: string | undefined;
      let committedProvisionalNumber: string | undefined;
      let numberReassigned = false;
      let allocatedNextSeq =
        payload.incrementBillSequence || payload.bill ? currentSeq + 1 : currentSeq;

      if (payload.bill) {
        const b = payload.bill;
        const requestedId = String(b.id);
        const clientTxnId = String(b.clientTransactionId || requestedId);
        const requestedNumber = String(b.billNumber ?? '').trim();
        const existingProvisional = b.provisionalBillNumber
          ? String(b.provisionalBillNumber)
          : null;

        // 1. Check if this immutable transaction ID / bill ID already exists (preserve issued number)
        const existingByTxn = await tx.execute({
          sql: `SELECT id, bill_number, provisional_bill_number
                FROM bills
                WHERE business_id = ? AND (id = ? OR client_transaction_id = ?)
                LIMIT 1`,
          args: [businessId, requestedId, clientTxnId],
        });

        let bid = requestedId;
        let finalBillNumber = requestedNumber;
        let provisionalBillNumber: string | null = existingProvisional;

        if (existingByTxn.rows.length > 0) {
          bid = String(existingByTxn.rows[0].id);
          finalBillNumber = String(existingByTxn.rows[0].bill_number);
          provisionalBillNumber = existingByTxn.rows[0].provisional_bill_number
            ? String(existingByTxn.rows[0].provisional_bill_number)
            : existingProvisional;
        } else {
          // 2. New bill: check if provisional OR colliding with another bill in this business
          const isProvisional =
            b.isProvisional === true ||
            /^#?PROV-/i.test(requestedNumber) ||
            requestedNumber.length === 0;

          let hasCollision = false;
          if (!isProvisional && requestedNumber.length > 0) {
            const colRes = await tx.execute({
              sql: 'SELECT id FROM bills WHERE business_id = ? AND bill_number = ? LIMIT 1',
              args: [businessId, requestedNumber],
            });
            hasCollision = colRes.rows.length > 0;
          }

          if (isProvisional || hasCollision) {
            let seqCursor = Math.max(currentSeq, 1001);
            let prefix = 'PC';
            const prefixMatch = requestedNumber.match(/^#?([A-Za-z0-9]+)-/);
            if (prefixMatch && prefixMatch[1].toUpperCase() !== 'PROV') {
              prefix = prefixMatch[1];
            }
            try {
              const seqRow = await tx.execute({
                sql: 'SELECT prefix, next_seq FROM bill_number_sequences WHERE business_id = ? LIMIT 1',
                args: [businessId],
              });
              if (seqRow.rows.length > 0) {
                seqCursor = Math.max(
                  seqCursor,
                  Number(seqRow.rows[0].next_seq ?? 1001),
                );
                if (!prefixMatch && seqRow.rows[0].prefix) {
                  prefix = String(seqRow.rows[0].prefix);
                }
              }
            } catch {
              // fallback if migration 004 hasn't created bill_number_sequences yet
            }

            let candidate = `#${prefix}-${seqCursor}`;
            for (let guard = 0; guard < 1000; guard++) {
              const chk = await tx.execute({
                sql: 'SELECT 1 FROM bills WHERE business_id = ? AND bill_number = ? LIMIT 1',
                args: [businessId, candidate],
              });
              if (chk.rows.length === 0) break;
              seqCursor++;
              candidate = `#${prefix}-${seqCursor}`;
            }

            provisionalBillNumber = requestedNumber || existingProvisional;
            finalBillNumber = candidate;
            numberReassigned = true;
            allocatedNextSeq = seqCursor + 1;

            try {
              await tx.execute({
                sql: `INSERT INTO bill_number_sequences (business_id, prefix, next_seq, updated_at)
                      VALUES (?, ?, ?, ?)
                      ON CONFLICT(business_id) DO UPDATE SET
                        next_seq = MAX(bill_number_sequences.next_seq, excluded.next_seq),
                        updated_at = excluded.updated_at`,
                args: [businessId, prefix, allocatedNextSeq, nowIso],
              });
            } catch {
              // ignore if pre-004
            }
          } else {
            try {
              await tx.execute({
                sql: `INSERT INTO bill_number_sequences (business_id, prefix, next_seq, updated_at)
                      VALUES (?, 'PC', ?, ?)
                      ON CONFLICT(business_id) DO UPDATE SET
                        next_seq = MAX(bill_number_sequences.next_seq, excluded.next_seq),
                        updated_at = excluded.updated_at`,
                args: [businessId, allocatedNextSeq, nowIso],
              });
            } catch {
              // ignore if pre-004
            }
          }
        }

        committedBillId = bid;
        committedBillNumber = finalBillNumber;
        committedProvisionalNumber = provisionalBillNumber ?? undefined;

        const payments = Array.isArray(b.payments) ? b.payments : [];
    const singlePayment =
      b.payment && typeof b.payment === 'object'
        ? (b.payment as Record<string, unknown>)
        : null;
    const paymentRowsToSync =
      payments.length > 0
        ? (payments as Array<Record<string, unknown>>)
        : singlePayment?.id
          ? [singlePayment]
          : [];
        tailStmts.push({
          sql: `INSERT INTO bills (id, business_id, bill_number, client_transaction_id, provisional_bill_number, order_id, order_number, order_type, table_id, table_label, customer_json, items_json, subtotal, discount, tax_amount, cgst_amount, sgst_amount, delivery_charge, delivery_instructions, total, payment_json, payments_json, cashier_name, created_at, status, closure_status, closed_at, closed_by, edit_history_json, is_printed, whatsapp_status, whatsapp_status_note, whatsapp_updated_at, refund_reason, refunded_at, refunded_by, is_sample_record, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                  business_id = excluded.business_id,
                  bill_number = bills.bill_number,
                  client_transaction_id = COALESCE(bills.client_transaction_id, excluded.client_transaction_id),
                  provisional_bill_number = COALESCE(bills.provisional_bill_number, excluded.provisional_bill_number),
                  order_id = excluded.order_id,
                  order_number = excluded.order_number,
                  order_type = excluded.order_type,
                  table_id = excluded.table_id,
                  table_label = excluded.table_label,
                  customer_json = excluded.customer_json,
                  items_json = excluded.items_json,
                  subtotal = excluded.subtotal,
                  discount = excluded.discount,
                  tax_amount = excluded.tax_amount,
                  cgst_amount = excluded.cgst_amount,
                  sgst_amount = excluded.sgst_amount,
                  delivery_charge = excluded.delivery_charge,
                  delivery_instructions = excluded.delivery_instructions,
                  total = excluded.total,
                  payment_json = excluded.payment_json,
                  payments_json = excluded.payments_json,
                  cashier_name = excluded.cashier_name,
                  status = excluded.status,
                  closure_status = excluded.closure_status,
                  closed_at = excluded.closed_at,
                  closed_by = excluded.closed_by,
                  edit_history_json = excluded.edit_history_json,
                  is_printed = excluded.is_printed,
                  whatsapp_status = excluded.whatsapp_status,
                  whatsapp_status_note = excluded.whatsapp_status_note,
                  whatsapp_updated_at = excluded.whatsapp_updated_at,
                  refund_reason = excluded.refund_reason,
                  refunded_at = excluded.refunded_at,
                  refunded_by = excluded.refunded_by,
                  is_sample_record = excluded.is_sample_record,
                  updated_at = excluded.updated_at`,
          args: [
            bid,
            businessId,
            finalBillNumber,
            clientTxnId,
            provisionalBillNumber,
            String(b.orderId ?? ''),
            String(b.orderNumber ?? finalBillNumber),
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

        for (const pm of paymentRowsToSync) {
          if (!pm?.id) continue;
          tailStmts.push({
            sql: `INSERT OR REPLACE INTO payments (id, business_id, bill_id, method, amount, status, cash_received, change_returned, reference_id, paid_at)
                  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            args: [
              String(pm.id),
              businessId,
              bid,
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
          tailStmts.push({
            sql: `INSERT OR REPLACE INTO refunds (id, business_id, bill_id, amount, reason, refunded_by, refunded_at)
                  VALUES (?, ?, ?, ?, ?, ?, ?)`,
            args: [
              `ref-${bid}`,
              businessId,
              bid,
              Number(b.total ?? 0),
              String(b.refundReason ?? 'Customer refund'),
              String(b.refundedBy ?? 'Manager'),
              String(b.refundedAt ?? nowIso),
            ],
          });
        }
      }

      if (payload.auditLog) {
        const log = payload.auditLog;
        tailStmts.push({
          sql: 'INSERT OR REPLACE INTO audit_logs (id, business_id, timestamp, actor_name, actor_role, action, details) VALUES (?, ?, ?, ?, ?, ?, ?)',
          args: [
            String(log.id),
            businessId,
            String(log.timestamp ?? nowIso),
            String(log.actorName ?? 'System'),
            String(log.actorRole ?? 'System'),
            String(log.action ?? ''),
            String(log.details ?? ''),
          ],
        });
      }

      const nextRev = currentRev + 1;
      const nextSeq = allocatedNextSeq;

      tailStmts.push({
        sql: `INSERT INTO tenant_state (business_id, schema_version, revision, next_bill_sequence, next_order_sequence, settings_json, updated_at)
              VALUES (?, 3, ?, ?, ?, '{}', ?)
              ON CONFLICT(business_id) DO UPDATE SET
                revision = excluded.revision,
                next_bill_sequence = excluded.next_bill_sequence,
                next_order_sequence = excluded.next_order_sequence,
                updated_at = excluded.updated_at`,
        args: [businessId, nextRev, nextSeq, currentOrderSeq, nowIso],
      });

      if (businessId === 'parota_co_main') {
        tailStmts.push({
          sql: `UPDATE business_settings SET revision = ?, next_bill_sequence = ?, updated_at = ? WHERE id = 1`,
          args: [nextRev, nextSeq, nowIso],
        });
      }

      if (tailStmts.length > 0) {
        await executeBatchedStatements(tx, tailStmts);
      }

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
              currentRev,
              nextRev,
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
      options?.metrics?.recordDbQuery(Date.now() - startedAt);
      invalidateSnapshotCache(businessId);
      return {
        ok: true,
        revision: nextRev,
        clientMutationId,
        billId: committedBillId,
        billNumber: committedBillNumber,
        provisionalBillNumber: committedProvisionalNumber,
        numberReassigned,
        orderId: committedOrderId,
        orderNumber: committedOrderNumber,
        orderNumberReassigned,
      };
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      options?.metrics?.recordDbError?.();
      console.error(
        `[SYNC_ERR] op=entity_commit businessId=${businessId} mutId=${clientMutationId ?? 'none'} err=${msg}`,
      );
      options?.metrics?.recordDbError?.();
      try {
        await tx.rollback();
      } catch {
        // ignore
      }
      return {
        ok: false,
        revision: 0,
        error: msg,
      };
    }
  });
}
