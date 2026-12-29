"""Legacy AWS sync script (kept for compatibility; hardcoded credentials removed)."""

import logging
import os
import mysql.connector
from dotenv import load_dotenv

import gvl
import database as local_db

logger = logging.getLogger(__name__)
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))


def sync_records():
    aws_db = None
    mycursor = None
    try:
        aws_db = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST", ""),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            user=os.getenv("MYSQL_USER", ""),
            password=os.getenv("MYSQL_PASSWORD", ""),
            database=os.getenv("MYSQL_DATABASE", ""),
            connection_timeout=10,
        )
        mycursor = aws_db.cursor()
        records = local_db.get_all_records()
        for x in records:
            record_id = x["_id"]
            sql = (
                "INSERT INTO server_monitoring "
                "(client_id,zone_id,device_id,device_name,param_id,param_name,value,dt,setpoint_low,setpoint_high,isAlarm) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
            )
            val = (
                gvl.client_id,
                gvl.zone_id,
                x["device_id"],
                x["device_name"],
                x["param_id"],
                x["param_name"],
                x["value"],
                x["dt"],
                x["setpoint_low"],
                x["setpoint_high"],
                x["isAlarm"],
            )
            mycursor.execute(sql, val)
            aws_db.commit()
            local_db.delete_record_by_id(record_id)
    except Exception as err:
        logger.error(f"Error while syncing data into AWS database: {err}")
    finally:
        if mycursor is not None:
            mycursor.close()
        if aws_db is not None and aws_db.is_connected():
            aws_db.close()
