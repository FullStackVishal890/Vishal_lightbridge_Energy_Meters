# Lightbridge Energy Meters — Reliability & Safety Improvements Report

## 1. How the Data Flows

1. **PLC / Meters -> App (`plc.py`, `main.py`)**: Every 10 minutes (configurable via `collection_interval_seconds`, default `600`s), the app polls the 4 Beckhoff TwinCAT ADS controllers (`ELECTRIC-PANEL-ROOM-CX`, `DOMESTIC-FLUSHING-CX`, `FIRE-PUMPS-CX`, `UB-JET-FAN`) for 41 electric meters (`total_watts`, `power_factor`, `VLL_average`, `VLN_average`, `avg_ampere`, `kwh`) using a single consistent `Asia/Kolkata` timestamp per cycle. Each controller has a bounded timeout (`plc_poll_timeout_seconds`, default `10`s), and ADS connections are always closed after reading.
2. **App -> Local SQLite (`sqlite_store.py`)**: Readings are saved to local SQLite (`data/lightbridge_electric_meters.db`, WAL mode) first. Only when the SQLite write succeeds does the app advance its last-collection timer.
3. **SQLite -> MySQL (`sync_worker.py`)**: A separate background thread wakes up every 30 minutes (`sync_interval_seconds`, default `1800`s) and uploads pending rows in batches of 100 (`sync_batch_size`) to the configured MySQL table (`lightbridge_test_electric_meters` during testing).
   - Invalid rows are moved to SQLite `failed_records` without blocking the batch.
   - If `(meter_id, dt)` already exists in MySQL with matching values, it is treated as already synced.
   - If `(meter_id, dt)` already exists in MySQL with different values, MySQL is **not** overwritten; the local row is moved to `failed_records` with the MySQL values for review.
   - Local rows are deleted from SQLite **only after** MySQL commits and a follow-up query confirms those keys are present in MySQL.
4. **MQTT (`mqtt_service.py`)**: Connects non-blockingly with TLS support when enabled and responds to `lightbridgeElectricMeters-ask` (`send-data`) by publishing the latest snapshot to `lightbridgeElectricMeters`.
5. **Alerts**: This codebase has **no** alert table usage or alert rules. (A generic `lightbridge_alerts` table exists in `lightbridge_db`, but no electric-meter alert logic exists in this app, so no alert rules were invented.)

---

## 2. File-by-File Changes

| File | Before | After | Why It Was Needed |
| :--- | :--- | :--- | :--- |
| `.gitignore` *(new)* | No `.gitignore` existed. | Ignores `.env`, `config.json`, `*.session`, `*.db*`, `logs/`, `__pycache__/`, `.pytest_cache/`. | Prevents secrets, local configs, databases, and logs from being committed to git. |
| `.env.example` *(new)* | No `.env` template existed. | Lists required MySQL and MQTT credential variables with `CHANGE_ME` placeholders. | Separates secrets from code and documents required environment variables. |
| `config.example.json` / `config.json` *(new)* | App read `../config.json` from the parent folder (an AQI config with `CHANGE_ME` values). | App-local `config.json` with non-secret settings (`mysql.table`, `sqlite.path`, `intervals`, `plc`, `logging`), defaulting `enable_reset_meter_values` to `false` and `sync_interval_seconds` to `1800`. | Ensures one clear config source and prevents parent-folder configs from overriding the app. |
| `config_loader.py` *(new)* | No config validation; crashed at import time with `KeyError` or connected to `CHANGE_ME`. | Loads only local `.env` and `config.json`, validates all required keys/types/placeholders, and fails fast with a clear `ConfigError`. | Catches missing or placeholder config at startup before polling or DB writes. |
| `logger_setup.py` *(new)* | Used scattered `print()` statements with no timestamps, levels, or log files. | Configures `RotatingFileHandler` + console output (`timestamp \| level \| module \| message`) and `ErrorThrottler` (300s cooldown). | Provides searchable rotating logs without repeating identical errors endlessly or leaking secrets. |
| `sqlite_store.py` *(new)* | No SQLite buffer existed; failed cloud writes fell back to local MySQL `root/root` or were lost. | Thread-safe SQLite store (WAL mode, `meter_readings` with `UNIQUE(meter_id, dt)`, and `failed_records`). | Guarantees readings survive restarts/outages and allows safe concurrent collection and sync. |
| `sync_worker.py` *(new)* | Cloud sync ran inline inside the main polling loop and deleted all local rows blindly. | Dedicated background thread syncing in batches of 100 every 30 min, validating records, checking duplicates/conflicts, and confirming MySQL commit before deleting from SQLite. | Prevents cloud outages or large backlogs from blocking meter collection and prevents data loss/overwrites. |
| `main.py` | Infinite blocking startup, leaked ADS connections every 2s, wrote `GVL.resetMeterValues` every 2s, blocked on MySQL inside collection loop, ended with `input("")`. | Validates config, starts `SyncWorker`, runs bounded non-blocking collection loop, writes SQLite first, gates `resetMeterValues` behind config flag (`false`), and handles `SIGINT`/`SIGTERM` cleanly. | Makes the app read-only by default, non-blocking, and resilient to PLC/DB/MQTT failures. |
| `plc.py` | `check_controller_availability()` looped forever on startup; no per-controller timeout; leaked connections. | Non-blocking startup probe, `poll_controllers()` with per-controller timeout and `finally: close()`, isolating dead controllers so healthy ones still save data. Legacy lighting functions kept in file per request. | Prevents a single unreachable PLC/meter from hanging the whole app. |
| `mqtt_service.py` | Called `username_pw_set()` and `tls_set()` *after* `connect()`, blocked forever in `while` loop, crashed on `paho-mqtt` 2.x, recursively called `connect()` in `on_disconnect`. | Compatible with `paho-mqtt` 2.x, sets auth/TLS *before* `connect()`, non-blocking retry via `ensure_connected()`, safe `publish()` and `disconnect()`. | Fixes TLS/auth ordering bug and prevents MQTT downtime from blocking PLC collection. |
| `gvl.py` | Loaded `../config.json` at import time and hardcoded 4 `controller_net_id` values (`192.168.20.55/60/56/62.1.1`). | Removed parent `config.json` import and all hardcoded Net IDs; `apply_controller_net_ids()` populates `controller_net_id` from `config_loader` while keeping `parameter_list` variable names unchanged. | Eliminates parent-folder config dependency and hardcoded PLC addresses. |
| `database.py` | Loaded `../config.json` and hardcoded `password="root"`. | Removed hardcoded credentials and parent config load; reads from `config_loader` with proper `close()` and logging. | Removes credentials from source code and fixes connection leaks. |
| `local_to_aws_data_sync.py` | Hardcoded AWS RDS host, user, and password (`Claypot#2202$`) in source code. | Reads credentials from `.env` via `os.getenv()` (kept file for compatibility per request). | Removes exposed production credentials from code/git. |

---

## 3. New Features & Bugs Fixed

### New Features
- Local `.env` + `config.json` separation with startup validation and `.gitignore` protection.
- Rotating file logging (`logs/lightbridge_electric_meters.log`) with error throttling.
- SQLite-first buffering (`data/lightbridge_electric_meters.db`) with `failed_records` quarantine table.
- Background `SyncWorker` thread (30-minute interval, 100-row batches, MySQL commit confirmation, duplicate/conflict detection).
- Read-only PLC mode by default (`enable_reset_meter_values: false`).

### Bugs Fixed
1. **Parent-folder config override**: `gvl.py` and `database.py` previously loaded `../config.json` (from the AQI project).
2. **ADS connection leak**: `main.py` opened a new `pyads.Connection` every 2 seconds without closing it.
3. **MQTT auth/TLS order**: `mqtt_service.py` called `username_pw_set()` and `tls_set()` *after* `connect()`, so they had no effect.
4. **Blocking startup & sync**: Unreachable PLCs, MQTT, or MySQL blocked the entire collection loop.
5. **Unconfirmed deletes**: Previously, `transfer_and_delete_data()` ran `DELETE FROM local_table` without verifying each row was committed and present in MySQL.
6. **Hardcoded credentials**: Removed `root`/`root` and AWS RDS credentials from `database.py` and `local_to_aws_data_sync.py`.

---

## 4. Setup and Run Instructions

1. **Create `.env` and `config.json`** in `c:\Vishal\lightbridge_Energy_Meters`:
   ```powershell
   Copy-Item .env.example .env
   Copy-Item config.example.json config.json
   ```
2. **Fill in `.env`** with real `MYSQL_*` and `MQTT_*` credentials.
3. **Verify `config.json`**:
   - For testing, keep `"table": "lightbridge_test_electric_meters"`.
   - For production (only after approval), set `"table": "lightbridge_electric_meters"`.
4. **Run the application**:
   ```powershell
   py main.py
   ```
5. **Run the automated test suite**:
   ```powershell
   py -m pytest -v tests/test_pipeline.py
   ```

---

## 5. Test Results

All 18 automated tests in `tests/test_pipeline.py` ran and **passed** (`18 passed in 6.11s`) against real SQLite and the live AWS MySQL test table `lightbridge_test_electric_meters`:

| Test Case | Result | Notes |
| :--- | :--- | :--- |
| Normal reading -> SQLite -> MySQL test table -> cleared from SQLite | **PASSED** | Verified row inserted into `lightbridge_test_electric_meters` and removed from SQLite. |
| MySQL / internet down, then restored | **PASSED** | Unreachable host preserved row in SQLite; restoring host synced and cleared it. |
| App restart with pending data | **PASSED** | Fresh `SQLiteStore` instance picked up pending row and synced to MySQL. |
| Duplicate and conflicting records | **PASSED** | Identical duplicate cleared as synced; conflicting value kept MySQL untouched and moved local row to `failed_records`. |
| One invalid record in a batch | **PASSED** | Invalid `dt` record moved to `failed_records`; the other 2 valid records synced to MySQL. |
| SQLite `NaN` constraint error reason | **PASSED** | Verified `NOT NULL constraint failed` is recorded accurately in `failed_records` instead of a misleading duplicate-conflict message. |
| SQLite write failure | **PASSED** | `OperationalError` raised cleanly without advancing collection state. |
| Unreachable controller | **PASSED** | Mocked `pyads.Connection` failure on controller 1 still collected healthy controller 2. |
| Unreachable single meter on healthy controller | **PASSED** | Mocked single-meter read failure did not stop other meters on the same controller. |
| Missing / placeholder config values | **PASSED** | Missing `.env` and `CHANGE_ME` values raised `ConfigError`. |
| `gvl.py` loads exact 4 `controller_net_id` values | **PASSED** | Verified `ELECTRIC-PANEL-ROOM-CX`, `DOMESTIC-FLUSHING-CX`, `FIRE-PUMPS-CX`, and `UB-JET-FAN` match original Net IDs. |
| Invalid AMS Net ID format validation (6 cases) | **PASSED** | `CHANGE_ME`, 4/5/7 octets, `>255`, and non-numeric values all raised `ConfigError`. |
| Running from a different working directory (service-style) | **PASSED** | Subprocess launched from a temp folder still found `.env` and loaded all 4 controllers. |
| `main.py` startup smoke test | **PASSED** | Started cleanly, logged active MySQL table and intervals, and handled unreachable PLC/MQTT without crashing. |

### Could Not Test Live
- **Live Beckhoff PLC ADS hardware**: No physical PLC on this machine's network (`Failed to open port on AMS router`), so PLC polling was tested with a mocked `pyads.Connection`.
- **Live MQTT broker**: `../config.json` had `CHANGE_ME` for MQTT, so live MQTT publish/subscribe could not be tested against a broker.
- **Compiled `.exe` binary**: No PyInstaller executable was built or run; `sys.frozen` path resolution in `config_loader.py` was added by inspection, and external-CWD execution was verified via Python subprocess.
- **Alerts table (`lightbridge_test_alerts_electric_meters`)**: Not applicable — no electric-meter alert table or alert logic exists in this codebase.

---

## 6. Items Still Pending / Requiring Approval

1. **Production MySQL Unique Key (Needs Approval)**:
   - `lightbridge_test_electric_meters` was created with `UNIQUE KEY uq_lightbridge_em_meter_dt (meter_id, dt)`.
   - Production `lightbridge_electric_meters` currently only has a non-unique `KEY idx_lightbridge_em_meter_dt_kwh (meter_id, dt, kwh)`. Adding `UNIQUE KEY uq_lightbridge_em_meter_dt (meter_id, dt)` to production requires checking/cleaning any existing duplicate `(meter_id, dt)` rows first.
2. **Rotate Exposed Credentials**:
   - The AWS RDS password (`Claypot#2202$` for `claypot_db_user`) was previously hardcoded in `local_to_aws_data_sync.py` and `../config.json`, and local MySQL `root`/`root` was in `database.py`. Both should be rotated, and the app should use a dedicated MySQL user with `SELECT, INSERT` (no `DELETE`/`DROP`/`ALTER`) on the target table.
3. **MQTT Credentials & TLS**:
   - Populate real `MQTT_BROKER_URL`, `MQTT_PORT`, `MQTT_USERNAME`, `MQTT_PASSWORD`, and `MQTT_USE_TLS=true` in `.env` before deploying.
4. **Alerts Table**:
   - No electric-meter alert logic or alert table exists in this codebase (`lightbridge_alerts` in `lightbridge_db` is a generic table not used here). Let us know if you want alert rules defined and `lightbridge_test_alerts_electric_meters` created.
5. **Minor Issues Noted (Not Changed)**:
   - `gvl.py` lists `em247` instead of `em23` (kept as-is to match PLC variables).
   - Unused legacy files/functions (`web_service.py`, `local_to_aws_data_sync.py`, `telegram_send_message` import in `main.py`, lighting functions in `plc.py`, AQI functions in `database.py`) were kept in place per your instruction.

---

## 7. 1-Minute Spoken Summary

> "We upgraded the `lightbridge_Energy_Meters` app so it never loses meter readings and never blocks collection if the internet or MySQL goes down. Previously, it read a config file from the parent folder, leaked PLC connections every two seconds, wrote `resetMeterValues` to the PLC, and could delete local data without confirming MySQL saved it. Now, all settings come from a local `.env` and `config.json` that are validated at startup, PLC writes are disabled by default, and every reading is saved to a local SQLite buffer first. A separate background worker syncs batches of 100 rows to MySQL every 30 minutes, confirms each row is committed in MySQL before removing it from SQLite, and quarantines invalid or conflicting rows without overwriting existing MySQL data. All 8 automated tests passed against the new `lightbridge_test_electric_meters` table, and we are ready to test with live PLC and MQTT credentials once you approve."

