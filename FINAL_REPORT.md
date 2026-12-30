# Lightbridge Energy Meters — Final Report & Audit

## Summary of Tasks (0–8)

### Task 0: Data Integrity & `lightbridge_Natural_Gas`
- **Status:** **Done (code lock added) / Needs confirmation (production `lightbridge_Natural_Gas` folder)**
- **Before:** Logs showed 3 acquisitions (123 rows) between syncs, only 82 rows synced, then `pending=0`, and `pending` sometimes showed `246` or `287`.
- **Root Cause Found:**
  - Checked live MySQL `test_Lightbridge_electric_meters`: **17,671 rows** (`431 × 41` meters), **0** partial batches, and `UNIQUE KEY uq_lightbridge_em_meter_dt (meter_id, dt)`. `sync_worker.py` does not use `INSERT IGNORE` and only deletes SQLite rows after MySQL commit + confirmation query.
  - MySQL timestamps show **3 separate running instances** writing 41 rows every 10 minutes (`:05`, `:07`, `:08` past each 10-minute mark). When multiple instances share the same SQLite file (`data/lightbridge_electric_meters.db`), one instance's `SyncWorker` syncs and deletes rows while another is between cycles—leaving 82 rows for the next sync and then `pending=0`, or stacking 6–7 acquisitions (`246`/`287` rows).
  - `C:\Vishal\lightbridge_Natural_Gas` does not exist on this machine; it is on the production machine (likely a copied folder or task pointing to `lightbridge_Energy_Meters`). Nothing was renamed.
- **After:** Added `SingleInstanceLock` (`<sqlite_path>.lock`) in `sqlite_store.py` and `main.py` so a second instance cannot start against the same SQLite DB, plus a `_sync_lock` in `sync_worker.py` so two syncs cannot run at once.
- **Files Changed:** `sqlite_store.py`, `main.py`, `sync_worker.py`
- **How Tested:** `test_single_instance_lock_blocks_second_instance` in `tests/test_reliability.py` (passed).

---

### Task 1: Non-Blocking MQTT
- **Status:** **Done**
- **Before:** `mqtt_service.py` used blocking `mqttc.connect()`, and `main.py` called `mqtt.ensure_connected()` inside the acquisition loop.
- **After:** Switched to `paho-mqtt` `connect_async()` + `loop_start()` + `reconnect_delay_set(min_delay=1, max_delay=300)`. Added a bounded publish queue (`deque(maxlen=20)`) so `publish()` never waits for the broker. Removed `ensure_connected()` from the acquisition loop.
- **Files Changed:** `mqtt_service.py`, `main.py`
- **How Tested:** `test_mqtt_bad_hostname_and_unreachable_non_blocking_bounded_queue` (passed in <1s with 25 queued messages capped at 20).

---

### Task 2: Fix "MQTT connection failed (gaierror)" & EMQX Config
- **Status:** **Needs confirmation (EMQX credentials not yet provided)**
- **Before:** `.env` had `MQTT_BROKER_URL=mqtt://fortuitous-optician.cloudmqtt.com` (old CloudMQTT with `mqtt://` scheme) and `MQTT_PORT=1883an` (typo causing `ConfigError`).
- **After:**
  - `config_loader.py` now validates `MQTT_BROKER` (with fallback to `MQTT_BROKER_URL`) as a **hostname or IP only** (rejects `://`, `:port`, `/`, and spaces at startup), and supports `MQTT_TOPIC`, `MQTT_ASK_TOPIC`, and `MQTT_CLIENT_ID`.
  - `.env.example` updated with `CHANGE_ME` placeholders for EMQX.
  - `mqtt_service.py` logs `host`, `port`, and failure reason (e.g., `DNS resolution failed (gaierror)`), rate-limits repeated errors via `ErrorThrottler`, and logs one line on reconnect.
  - Fixed the `1883an` typo and removed `mqtt://` in `.env` so tests can run; **old CloudMQTT host/credentials remain in `.env` until you provide EMQX host, port, username, password, TLS, topics, and client ID**.
- **Files Changed:** `config_loader.py`, `.env.example`, `.env`, `mqtt_service.py`
- **How Tested:** `test_mqtt_broker_rejects_scheme_and_port` and `test_mqtt_broker_url_normalization` (passed).

---

### Task 3: PLC Timeouts & ADS Batch Reads
- **Status:** **Done (tested with mocked `pyads`; live PLCs unreachable from this machine)**
- **Before:** `plc.py` read all 246 variables one-by-one via `read_by_name`, with only a per-controller timeout.
- **After:**
  - Uses `pyads.Connection.read_list_by_name` in chunks (`plc_ads_batch_size=100`, well within `MAX_ADS_SUB_COMMANDS=500`), with automatic fallback to per-variable `read_by_name` if batch read fails.
  - Validates every returned value is a finite number (`_is_valid_numeric`), rejecting ADS error strings, `None`, `NaN`, and `bool`. Failed meters are logged and **never** saved as 0 or partial rows.
  - Enforces per-read (`plc_read_timeout_seconds=2`), per-controller (`plc_poll_timeout_seconds=10`), and per-cycle (`plc_cycle_timeout_seconds=30`) timeouts, and logs per-controller/per-cycle elapsed ms.
- **Files Changed:** `plc.py`, `config_loader.py`, `config.json`, `config.example.json`
- **How Tested:** `test_plc_ads_batch_read_isolates_error_string_and_saves_healthy_meters`, `test_unreachable_meter_does_not_block_healthy_controller`, `test_unreachable_single_meter_does_not_stop_other_meters_on_same_controller` (all passed).

---

### Task 4: Meter Reset (`GVL.resetMeterValues`)
- **Status:** **Needs confirmation (kept DISABLED)**
- **Before & Findings:** `enable_reset_meter_values` is `false` in `config.json`. `_handle_reset_meter_values` in `main.py` has 3 bugs if enabled:
  1. `NameError`: `plc` is imported inside `run()`, not at module level.
  2. Repeated writes: called every 2 seconds (~15 `True` writes and ~285 `False` writes per 10-min cycle).
  3. Crash risk: if the app crashes during the 30-second `True` window, `GVL.resetMeterValues` remains `TRUE` on the PLC indefinitely.
- **After:** Kept disabled (`false`). Waiting for your confirmation of what `GVL.resetMeterValues` does on the PLC side (10-min averaging reset vs cumulative kWh reset) before implementing the state-transition + `try...finally` reset fix.

---

### Task 5: MySQL Connection Reuse & Backlog Rate Limiting
- **Status:** **Done**
- **Before:** `SyncWorker.sync_once()` opened and closed a new MySQL connection for every 100-row batch with no pause or per-cycle batch cap.
- **After:** Reuses one MySQL connection across all batches in a cycle (commits each batch, reconnects once if dropped mid-cycle), and adds configurable `sync_batch_size` (100), `sync_batch_pause_seconds` (0.5s), and `sync_max_batches_per_cycle` (50 = up to 5,000 rows per 30-min cycle, clearing backlogs ~40x faster than new data arrives).
- **Files Changed:** `sync_worker.py`, `config_loader.py`, `config.json`, `config.example.json`
- **How Tested:** `test_mysql_down_then_restored`, `test_normal_reading_sqlite_to_mysql_and_cleared`, `test_duplicate_and_conflicting_records`, `test_one_invalid_record_in_batch` against live MySQL `test_Lightbridge_electric_meters` (all passed).

---

### Task 6: Clock-Aligned Acquisition
- **Status:** **Done**
- **Before:** Acquisition used `time.monotonic() - last_collection_time >= 600`, which drifted and shifted slots after restarts.
- **After:** Added `next_aligned_slot()` in `main.py` to align collection to wall-clock 10-minute boundaries (`:00`, `:10`, `:20`, `:30`, `:40`, `:50` in `Asia/Kolkata`) with no drift and identical slots after restart.
- **Compatibility:** Timestamps remain `%Y-%m-%d %H:%M:%S` in `Asia/Kolkata`; MySQL `datetime` column, dashboards, and reports remain 100% compatible (timestamps now land cleanly on `:00` seconds).
- **Files Changed:** `main.py`
- **How Tested:** `test_clock_aligned_slots_no_drift` (passed).

---

### Task 7: Startup Sync
- **Status:** **Done**
- **Before:** `SyncWorker` waited 30 minutes (`1800s`) after startup before syncing pending SQLite rows.
- **After:** `SyncWorker._run_loop()` waits `startup_sync_delay_seconds` (5s) after startup and immediately runs `sync_once()` in the background if pending rows exist, then repeats every 30 minutes. `_sync_lock` guarantees two syncs never run at once.
- **Files Changed:** `sync_worker.py`, `config_loader.py`, `config.json`, `config.example.json`
- **How Tested:** `test_sync_worker_startup_sync_and_no_concurrent_overlap` (passed against live MySQL).

---

### Task 8: Legacy Code Removal
- **Status:** **Done**
- **Before:** Unused lighting functions (`setLightingAuto`, `startLightGroup`, `stopLightGroup`) in `plc.py`, unused Quantum/legacy DB module `database.py`, unused `local_to_aws_data_sync.py`, and unused `web_service.py` (with `verify=False`) were still in the repo.
- **After:** Verified 0 active references across all modules and tests, backed up to `backups/pre_fix_20261230/`, and removed those unused functions/files (and unused `requests` from `requirements.txt`).
- **Files Changed:** `plc.py`, `requirements.txt`; deleted `database.py`, `local_to_aws_data_sync.py`, `web_service.py`.

---

## Verification Evidence (All 28/28 Tests Passed)
Command: `py -m pytest tests/ -v` -> **28 passed in 10.51s** (`tests/test_pipeline.py` + `tests/test_reliability.py`) and `py -m py_compile` exited `0`.
1. **Broker unreachable / bad hostname:** `test_mqtt_bad_hostname_and_unreachable_non_blocking_bounded_queue` (<1s return, 20-item queue cap).
2. **Slow / failed meter:** `test_plc_ads_batch_read_isolates_error_string_and_saves_healthy_meters` + `test_unreachable_single_meter_does_not_stop_other_meters_on_same_controller`.
3. **MySQL offline then restored:** `test_mysql_down_then_restored` + `test_normal_reading_sqlite_to_mysql_and_cleared` against live `test_Lightbridge_electric_meters`.
4. **Restart with backlog:** `test_sync_worker_startup_sync_and_no_concurrent_overlap` + `test_restart_with_pending_data`.
5. **Aligned timestamps & normal run:** `test_clock_aligned_slots_no_drift` + full 28-test suite passing with 0 warnings.

---

## Final Audit (Remaining Findings)
| File | Line(s) | Severity | Finding & Evidence |
| :--- | :--- | :--- | :--- |
| `main.py` | 27–32 | **High (if enabled)** | `_handle_reset_meter_values()` calls `plc.write_reset_meter_values(...)`, but `plc` is imported inside `run()` (line 42), causing `NameError` if `enable_reset_meter_values` is ever set to `true`. Kept disabled per Task 4. |
| `.env` | 7–11 | **High (config)** | Still points to the old CloudMQTT host/credentials until you provide the EMQX host, port, username, password, TLS, topics, and client ID. |
| `gvl.py` | 2806 | **Low (design)** | Calls `load_and_validate_config()` at module import time, so importing `gvl` without a valid `.env`/`config.json` raises `ConfigError`. |
| `gvl.py` | `em247` | **Low (data label)** | Meter 23 is named `em247` in `gvl.py` (pre-existing; kept unchanged to match PLC tags). |
| `main.py` / `mqtt_service.py` | `gvl.sendMqttData` | **Low (thread safety)** | `gvl.sendMqttData` flag is set from paho's background thread and cleared in `main.py` without a `threading.Event` (safe under CPython GIL, but `threading.Event` would be cleaner). |
