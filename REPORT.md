# Lightbridge Energy Meters — Fix & Verification Report

## 1. Root Cause: Why Data Was Not Reaching the MySQL Test Table
1. **Wrong MySQL table name in `config.json`:**
   - `config.json` was configured with `"table": "lightbridge_test_electric_meters"`.
   - That table **does not exist** in `lightbridge_db`. The actual table in MySQL is `test_Lightbridge_electric_meters` (case-sensitive naming).
2. **Missing alerts table integration:**
   - Neither the current codebase nor the `info/` reference folder had any code writing to `test_Lightbridge_electric_meters_alerts`.
3. **Environment / connectivity gaps on this machine:**
   - **MQTT:** `info/` did not contain the real MQTT broker credentials (originally stored in a parent `config.json` that was replaced). `.env` still has placeholder/test MQTT values (`localhost:1883`), so MQTT connection fails with `WinError 10061`.
   - **PLCs:** The 4 Beckhoff PLCs (`192.168.20.55.1.1`, `.60.1.1`, `.56.1.1`, `.62.1.1`) are not reachable from this machine (`Failed to open port on AMS router`), so `0` live readings were collected into local SQLite.

## 2. Changes Made (Before & After)

### A. `.gitignore`
- **Before:** Ignored `.env` and `config.json`, but did not ignore `info/`.
- **After:** Added `info/` to `.gitignore`.
- **Why:** Keeps the read-only reference folder out of git tracking (verified neither `.env` nor `info/` is tracked).

### B. `config.json` and `config.example.json`
- **Before:** `config.json` had `"table": "lightbridge_test_electric_meters"` and no `alerts_table`. `config.example.json` had no `alerts_table`.
- **After:**
  - `config.json`: `"table": "test_Lightbridge_electric_meters"` and `"alerts_table": "test_Lightbridge_electric_meters_alerts"`.
  - `config.example.json`: added `"alerts_table": "lightbridge_alerts"`.
- **Why:** Points the sync worker to the exact existing MySQL test tables (`sync_interval_seconds` remains `1800` / 30 minutes).

### C. `config_loader.py`
- **Before:** Only validated `mysql.table`.
- **After:** Validates `mysql.alerts_table` (with `_TABLE_NAME_RE`, defaulting to `"lightbridge_alerts"` if omitted) and returns it in the `mysql` config dict.
- **Why:** Ensures the alerts table name is validated at startup like the data table name.

### D. `sync_worker.py` and `main.py`
- **Before:**
  - No method to write alerts to MySQL.
  - In `sync_worker.py`, when a MySQL connection error occurred, the end-of-cycle log still printed `"Sync cycle complete: no pending records to sync"`.
- **After:**
  - Added `SyncWorker.record_alert(alert_type, message, dt_str=None)` to insert `(dt, type, message, ack=0)` into `alerts_table` without crashing if MySQL is offline.
  - Called `record_alert` on invalid/conflicting records in `sync_worker.py` and (via a non-blocking daemon thread, throttled by `ErrorThrottler`) when all PLC controllers are unavailable in `main.py`.
  - Fixed `sync_once()` logging so MySQL connection errors log `"Sync cycle incomplete due to MySQL connection error"` instead of `"no pending records to sync"`.
- **Why:** Ensures operational alerts reach `test_Lightbridge_electric_meters_alerts` without blocking data collection or crashing the app, and keeps logs accurate.

### E. `mqtt_service.py`
- **Before:** Created `mqtt.Client` without an explicit `client_id`, and passed `MQTT_BROKER_URL` directly to `mqttc.connect()` (which caused `socket.gaierror` if a scheme like `mqtts://` or `:port` was included).
- **After:** Generates a unique `client_id` (`lightbridge_em_<pid>_<timestamp>`) and normalizes `MQTT_BROKER_URL` via `_normalize_broker_host()` to strip any scheme, path, or `:port` before connecting.
- **Why:** Prevents test runs from colliding with a live instance on the same MQTT broker and prevents `gaierror` when `MQTT_BROKER_URL` is formatted as a URL.

### F. `tests/test_pipeline.py`
- **Before:** Asserted `cfg["mysql"]["table"] == "lightbridge_test_electric_meters"` and had no alert table test.
- **After:** Updated assertions to `test_Lightbridge_electric_meters` and `test_Lightbridge_electric_meters_alerts`, and added `test_record_alert_to_mysql_and_offline_graceful`.
- **Why:** Verifies both test tables and offline resilience.

## 3. Test Results
- **Syntax & import check (`py -m py_compile ...`):** Passed (exit code 0).
- **Full test suite (`py -m pytest tests/test_pipeline.py -v`):** **22/22 passed** against the real MySQL database (`lightbridge_db`), including:
  - Normal flow: SQLite save -> MySQL insert & commit to `test_Lightbridge_electric_meters` -> SQLite delete.
  - MySQL offline then back online: rows stay in SQLite while offline, sync cleanly without duplicates when MySQL recovers.
  - Restart with unsynced data: new worker instance picks up pending SQLite rows and syncs them.
  - Alerts table: row inserted into `test_Lightbridge_electric_meters_alerts` and offline MySQL handled gracefully.
  - MQTT broker URL normalization (`_normalize_broker_host`).
- **App startup check (`py main.py`):** Starts cleanly (`collection=600s, sync=1800s`), handles unreachable PLCs without crashing, and shuts down cleanly.

## 4. Pending / Could Not Be Tested Here
1. **Real MQTT broker credentials:** Not present in `info/`. `.env` still has placeholder values (`localhost:1883`, `test_user`, `test_pass`) and needs the real `MQTT_BROKER_URL`, `MQTT_PORT`, `MQTT_USERNAME`, `MQTT_PASSWORD`, and `MQTT_USE_TLS` values.
2. **Live PLC polling:** The 4 Beckhoff PLCs are not reachable from this machine (`Failed to open port on AMS router`), so live `pyads` reads from the physical controllers could not be tested here.
3. **Other observations (left untouched):**
   - `database.py` and `local_to_aws_data_sync.py` are legacy compatibility modules not used by `main.py`.
   - `info/local_to_aws_data_sync.py` points to `claypot_db` (kept read-only as reference).
