# PAROTA & CO. POS — Turso Cloud Backend (`parota_co_backend`)

Node.js + TypeScript + Express + `@libsql/client` (Turso) + WebSocket (`ws`) backend providing a single authorized company login and real-time multi-device synchronization for the Flutter POS app.

## 1. Setup & Environment

1. Copy `.env.example` to `.env`:
   ```bash
   cp .env.example .env
   ```
2. Fill in your real Turso credentials in `.env` (never commit `.env` or embed tokens in Flutter):
   - `TURSO_DATABASE_URL` (e.g. `libsql://parota-co-pos-<org>.turso.io`)
   - `TURSO_AUTH_TOKEN`
   - `JWT_SECRET` (random 64+ hex char string)
   - `ADMIN_EMAIL` & `ADMIN_PASSWORD` (used only for one-time `init-account`)
3. Install dependencies, run SQL migrations, and initialize the single authorized company account:
   ```bash
   npm install
   npm run migrate
   npm run init-account
   npm run build
   npm start
   ```

## 2. REST API Endpoints

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/health` | Public | Server liveness check |
| `POST` | `/api/auth/login` | Public | Single company login (`email`, `password`) → returns JWT + user |
| `GET` | `/api/auth/me` | Bearer JWT | Validates active session token |
| `GET` | `/api/sync/snapshot` | Bearer JWT | Fetches full shared POS snapshot from Turso SQL tables |
| `POST` | `/api/sync/migrate` | Bearer JWT | One-time atomic migration from local `SharedPreferences` JSON |
| `POST` | `/api/sync/commit` | Bearer JWT | Transactional commit with optimistic revision & stock conflict validation |

> There is intentionally **no** `/register`, `/signup`, or user-creation endpoint. The `company_account` table enforces `CHECK (id = 1)`.

## 3. WebSocket Events (`/ws?token=<JWT>&deviceId=<id>&lastRevision=<n>`)

- **Authentication:** Invalid or missing JWT closes the socket with code `4001 Unauthorized`.
- **`CONNECTED`:** Sent immediately after authenticating the device.
- **`SNAPSHOT_UPDATED`:** Broadcast to all connected devices **only after** a Turso write transaction commits (`{ type, revision, actorDeviceId, timestamp }`).
- **`SYNC_REQUIRED`:** Sent on reconnect if `serverRevision > lastRevision` for missed-event recovery.

## 4. Connecting the Flutter App

Build or run Flutter with `--dart-define=POS_API_BASE_URL=https://your-backend-domain`:
```bash
flutter build apk --release --dart-define=POS_API_BASE_URL=https://api.yourdomain.com
```
