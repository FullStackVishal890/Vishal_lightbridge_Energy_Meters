-- Lightbridge Energy Meters - MySQL Schema Setup Script (Version 4)
-- Run this script manually with appropriate privileges; the application does not run DDL at runtime.

-- 1. Production meter readings table
CREATE TABLE IF NOT EXISTS lightbridge_electric_meters (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    meter_id VARCHAR(64) NOT NULL,
    meter_name VARCHAR(128) NOT NULL,
    total_watts DOUBLE NULL,
    power_factor DOUBLE NULL,
    VLL_average DOUBLE NULL,
    VLN_average DOUBLE NULL,
    avg_ampere DOUBLE NULL,
    kwh DOUBLE NULL,
    dt DATETIME NOT NULL,
    UNIQUE KEY uniq_meter_dt (meter_id, dt)
);

-- 2. Test meter readings table
CREATE TABLE IF NOT EXISTS test_lightbridge_electric_meters (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    meter_id VARCHAR(64) NOT NULL,
    meter_name VARCHAR(128) NOT NULL,
    total_watts DOUBLE NULL,
    power_factor DOUBLE NULL,
    VLL_average DOUBLE NULL,
    VLN_average DOUBLE NULL,
    avg_ampere DOUBLE NULL,
    kwh DOUBLE NULL,
    dt DATETIME NOT NULL,
    UNIQUE KEY uniq_meter_dt (meter_id, dt)
);

-- 3. Production PLC connection events table (UUID + revision)
CREATE TABLE IF NOT EXISTS lightbridge_plc_connection_events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    event_uuid CHAR(36) NOT NULL,
    sqlite_event_id INT NULL,
    plc_identifier VARCHAR(64) NOT NULL,
    plc_name VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL,
    disconnected_time DATETIME NOT NULL,
    reconnected_time DATETIME NULL,
    disconnection_email_sent TINYINT(1) NOT NULL DEFAULT 0,
    reconnection_email_sent TINYINT(1) NOT NULL DEFAULT 0,
    revision INT NOT NULL DEFAULT 1,
    updated_at DATETIME NOT NULL,
    UNIQUE KEY uniq_event_uuid (event_uuid)
);

-- 4. Test PLC connection events table
CREATE TABLE IF NOT EXISTS test_lightbridge_plc_connection_events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    event_uuid CHAR(36) NOT NULL,
    sqlite_event_id INT NULL,
    plc_identifier VARCHAR(64) NOT NULL,
    plc_name VARCHAR(128) NOT NULL,
    status VARCHAR(32) NOT NULL,
    disconnected_time DATETIME NOT NULL,
    reconnected_time DATETIME NULL,
    disconnection_email_sent TINYINT(1) NOT NULL DEFAULT 0,
    reconnection_email_sent TINYINT(1) NOT NULL DEFAULT 0,
    revision INT NOT NULL DEFAULT 1,
    updated_at DATETIME NOT NULL,
    UNIQUE KEY uniq_event_uuid (event_uuid)
);

-- 5. Production & Test operational alerts tables
CREATE TABLE IF NOT EXISTS lightbridge_alerts (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATETIME NOT NULL,
    type INT NOT NULL,
    message VARCHAR(300) NOT NULL,
    ack TINYINT(1) NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS test_lightbridge_electric_meters_alerts (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    dt DATETIME NOT NULL,
    type INT NOT NULL,
    message VARCHAR(300) NOT NULL,
    ack TINYINT(1) NOT NULL DEFAULT 0
);

-- Migration statements for existing Version 3 databases:
-- ALTER TABLE lightbridge_electric_meters MODIFY total_watts DOUBLE NULL, MODIFY power_factor DOUBLE NULL, MODIFY VLL_average DOUBLE NULL, MODIFY VLN_average DOUBLE NULL, MODIFY avg_ampere DOUBLE NULL, MODIFY kwh DOUBLE NULL;
-- ALTER TABLE lightbridge_electric_meters ADD UNIQUE KEY uniq_meter_dt (meter_id, dt);
-- ALTER TABLE lightbridge_plc_connection_events ADD COLUMN event_uuid CHAR(36) NULL AFTER id, ADD COLUMN revision INT NOT NULL DEFAULT 1 AFTER reconnection_email_sent;
-- UPDATE lightbridge_plc_connection_events SET event_uuid = UUID() WHERE event_uuid IS NULL;
-- ALTER TABLE lightbridge_plc_connection_events MODIFY event_uuid CHAR(36) NOT NULL, DROP INDEX uniq_sqlite_event_id, ADD UNIQUE KEY uniq_event_uuid (event_uuid);
