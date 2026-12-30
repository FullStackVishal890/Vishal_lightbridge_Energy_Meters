"""Legacy database helpers (kept for compatibility; credentials come from .env/config)."""

from datetime import datetime
import logging
import mysql.connector

from config_loader import ConfigError, load_and_validate_config

logger = logging.getLogger(__name__)


def _get_mysql_params():
    cfg = load_and_validate_config()
    m = cfg["mysql"]
    return (
        {
            "host": m["host"],
            "port": m["port"],
            "user": m["user"],
            "password": m["password"],
            "database": m["database"],
            "connection_timeout": m["connect_timeout_seconds"],
        },
        m["table"],
    )


def insert_record(data):
    """Insert a single meter record into the configured MySQL table."""
    mydb = None
    mycursor = None
    try:
        conn_params, table_name = _get_mysql_params()
        mydb = mysql.connector.connect(**conn_params)
        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sql = (
            f"INSERT INTO {table_name} "
            "(meter_id,meter_name,total_watts,power_factor,VLL_average,VLN_average,avg_ampere,kwh,dt) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)"
        )
        val = (
            data["item_id"],
            data["item_name"],
            data["parameters"]["totalWatts"],
            data["parameters"]["powerFactor"],
            data["parameters"]["VLLAverage"],
            data["parameters"]["VLNAverage"],
            data["parameters"]["avgAmp"],
            data["parameters"]["Kwh"],
            timestamp,
        )
        mycursor.execute(sql, val)
        mydb.commit()
    except (ConfigError, mysql.connector.Error, KeyError) as exc:
        logger.error(f"Error while inserting data to MySQL: {exc}")
    finally:
        if mycursor is not None:
            mycursor.close()
        if mydb is not None and mydb.is_connected():
            mydb.close()


def get_previous_em_records():
    """Legacy helper retained for compatibility."""
    mydb = None
    mycursor = None
    try:
        conn_params, _ = _get_mysql_params()
        mydb = mysql.connector.connect(**conn_params)
        mycursor = mydb.cursor()
        results = []
        for meter_id in ("em5", "em6", "em8"):
            mycursor.execute(
                "SELECT kwh FROM quantum_electric_meters WHERE meter_id=%s and kwh>0 ORDER BY id desc LIMIT 1",
                (meter_id,),
            )
            rows = mycursor.fetchall()
            results.append(rows[0][0] if rows else 0)
        return results
    except Exception as exc:
        logger.error(f"Error while retrieving em5, em6, em8 data: {exc}")
        return [0, 0, 0]
    finally:
        if mycursor is not None:
            mycursor.close()
        if mydb is not None and mydb.is_connected():
            mydb.close()


def insert_air_quality_record(data):
    """Legacy helper retained for compatibility."""
    mydb = None
    mycursor = None
    try:
        conn_params, _ = _get_mysql_params()
        mydb = mysql.connector.connect(**conn_params)
        mycursor = mydb.cursor()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sql = "INSERT INTO quantum_air_quality(loc,dt,temp,rh,co2,pm25,pm10,tvoc) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
        val = (data["id"], timestamp, data["temp"], data["rh"], data["co2"], data["pm25"], data["pm10"], data["tvoc"])
        mycursor.execute(sql, val)
        mydb.commit()
        return True
    except Exception as exc:
        logger.error(f"Error while inserting Air Quality data: {exc}")
        return False
    finally:
        if mycursor is not None:
            mycursor.close()
        if mydb is not None and mydb.is_connected():
            mydb.close()
