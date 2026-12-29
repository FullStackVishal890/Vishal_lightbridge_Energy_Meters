import json
import pyads
import json
import os

import os
from config_loader import ConfigError, load_and_validate_config

client_id = 15
location_id=7
zone_id=11
zone_name=''

controller_port = 851 # use 801 for tc2, use 851 for tc3
plc_val_prefix = '.' # use . for tc2, use .GVL for tc3


sendMqttData = False
mqtt_broker_details = None


parameter_list = [
    {
        "device_type" : "electricMeters",
        "mqtt_topic" : "lightbridgeElectricMeters",
        "table" : "lightbridge_electric_meters",
        "frequency" : 3600,
        "counter" : 0,
        "controllers" : [
            {
                "controller_name": "ELECTRIC-PANEL-ROOM-CX",
                "controller_net_id": "",
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    {
                        "id" : "em1",
                        "name" : "Electric Meter 1",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter1TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter1PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter1VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter1VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter1AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter1Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                             
                        
                           
                        
                    },
                    {
                        "id" : "em2",
                        "name" : "Electric Meter 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter2TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter2PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter2VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter2VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter2AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter2Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em3",
                        "name" : "Electric Meter 3",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter3TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter3PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter3VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter3VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter3AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter3Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }] 
                    },
                    {
                        "id" : "em4",
                        "name" : "Electric Meter 4",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter4TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter4PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter4VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter4VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter4AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter4Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em5",
                        "name" : "Electric Meter 5",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter5TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter5PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter5VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter5VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter5AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter5Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em6",
                        "name" : "Electric Meter 6",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter6TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter6PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter6VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter6VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter6AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter6Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em7",
                        "name" : "Electric Meter 7",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter7TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter7PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter7VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter7VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter7AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter7Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em8",
                        "name" : "Electric Meter 8",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter8TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter8PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter8VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter8VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter8AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter8Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em9",
                        "name" : "Electric Meter 9",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter9TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter9PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter9VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter9VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter9AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter9Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em10",
                        "name" : "Electric Meter 10",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter10TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter10PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter10VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter10VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter10AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter10Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em11",
                        "name" : "Electric Meter 11",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter11TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter11PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter11VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter11VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter11AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter11Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em12",
                        "name" : "Electric Meter 12",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter12TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter12PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter12VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter12VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter12AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter12Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em13",
                        "name" : "Electric Meter 13",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter13TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter13PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter13VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter13VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter13AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter13Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em14",
                        "name" : "Electric Meter 14",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter14TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter14PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter14VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter14VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter14AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter14Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em15",
                        "name" : "Electric Meter 15",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter15TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter15PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter15VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter15VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter15AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter15Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em16",
                        "name" : "Electric Meter 16",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter16TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter16PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter16VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter16VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter16AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter16Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em17",
                        "name" : "Electric Meter 17",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter17TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter17PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter17VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter17VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter17AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter17Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em18",
                        "name" : "Electric Meter 18",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter18TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter18PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter18VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter18VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter18AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter18Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em19",
                        "name" : "Electric Meter 19",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter19TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter19PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter19VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter19VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter19AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter19Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em20",
                        "name" : "Electric Meter 20",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter20TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter20PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter20VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter20VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter20AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter20Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                     {
                        "id" : "em21",
                        "name" : "Electric Meter 21",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter21TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter21PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter21VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter21VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter21AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter21Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em22",
                        "name" : "Electric Meter 22",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter22TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter22PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter22VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter22VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter22AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter22Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                    {
                        "id" : "em247",
                        "name" : "Electric Meter 247",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter247TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter247PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter247VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter247VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter247AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter247Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                      {
                        "id" : "em24",
                        "name" : "Electric Meter 24",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter24TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" :"totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":26
                            },
                            {
                                "PLCVariableName" : "electricMeter24PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":27
                            },
                            {
                                "PLCVariableName" : "electricMeter24VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":28
                            },
                            {
                                "PLCVariableName" : "electricMeter24VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":29
                            },
                            {
                                "PLCVariableName" : "electricMeter24AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":30
                            },
                            {
                                "PLCVariableName" : "electricMeter24Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                # "columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":31
                            }
                        ]
                    },
                    {
                        "id" : "em25",
                        "name" : "Electric Meter 25",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter25TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter25PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter25VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter25VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter25AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter25Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                    },
                     {
                        "id" : "em26",
                        "name" : "Electric Meter 26",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter26TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter26PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter26VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter26VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter26AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter26Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                       {
                        "id" : "em27",
                        "name" : "Electric Meter 27",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter27TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter27PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter27VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter27VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter27AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter27Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                                          {
                        "id" : "em28",
                        "name" : "Electric Meter 28",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter28TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter28PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter28VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter28VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter28AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter28Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                    {
                        "id" : "em29",
                        "name" : "Electric Meter 29",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter29TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter29PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter29VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter29VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter29AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter29Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                                      {
                        "id" : "em30",
                        "name" : "Electric Meter 30",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter30TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter30PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter30VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter30VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter30AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter30Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                                      {
                        "id" : "em31",
                        "name" : "Electric Meter 31",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter31TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter31PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter31VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter31VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter31AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter31Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                                          {
                        "id" : "em32",
                        "name" : "Electric Meter 31",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter32TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter32PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter32VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter32VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter32AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter32Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                                          {
                        "id" : "em33",
                        "name" : "Electric Meter 33",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter33TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter33PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter33VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter33VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter33AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter33Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                    {
                        "id" : "em34",
                        "name" : "Electric Meter 34",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter34TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter34PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter34VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter34VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter34AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter34Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                   

                ]
            },#end 1st controller

               {
            
                "controller_name": "DOMESTIC-FLUSHING-CX",
                "controller_net_id": "",
                "dbWrite" : True,
                "controllerObj": None,
                "items" :
                    [
                    {
                        "id" : "em35",
                        "name" : "Electric Meter 35",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter35TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter35PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter35VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter35VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter35AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter35Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                    {
                        "id" : "em36",
                        "name" : "Electric Meter 36",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter36TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter36PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter36VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter36VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter36AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter36Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                    {
                        "id" : "em37",
                        "name" : "Electric Meter 37",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter37TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter37PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter37VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter37VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter37AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter37Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                    {
                        "id" : "em38",
                        "name" : "Electric Meter 38",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter38TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter38PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter38VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter38VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter38AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter38Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    },
                    {
                        "id" : "em39",
                        "name" : "Electric Meter 39",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter39TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter39PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter39VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter39VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter39AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter39Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
            
                    }
                ]
            },
            {
            
                "controller_name": "FIRE-PUMPS-CX",
                "controller_net_id": "",
                "dbWrite" : True,
                "controllerObj": None,
                "items" :
                    [
                    {
                        "id" : "em40",
                        "name" : "Electric Meter 40",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter40TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter40PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter40VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter40VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter40AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter40Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                    }
                ]
            },
             {
            
                "controller_name": "UB-JET-FAN",
                "controller_net_id": "",
                "dbWrite" : True,
                "controllerObj": None,
                "items" :
                    [
                    {
                        "id" : "em41",
                        "name" : "Electric Meter 41",
                        "parameters" : [
                            {
                                "PLCVariableName" : "electricMeter41TotalWatts",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "totalWatts",
                                "columnName" : "total_watts",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "electricMeter41PowerFactor",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "powerFactor",
                                "columnName" : "power_factor",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "electricMeter41VLLAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLLAverage",
                                "columnName" : "VLL_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "electricMeter41VLNAverage",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "VLNAverage",
                                "columnName" : "VLN_average",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "electricMeter41AvgAmp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "avgAmp",
                                "columnName" : "avg_ampere",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "electricMeter41Kwh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "Kwh",
                                "columnName" : "kwh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                    }
                ]
            }
                    # Controller 2 
           
        ]
    }
        ]



pyads_datatype_map = {
    'REAL' : pyads.PLCTYPE_REAL,
    'BOOL' : pyads.PLCTYPE_BOOL
}

previous_temperature_reading = 0
temperature_difference_trigger = 0.005
fan_trigger_temperature = 30
fan_mode = 0 #0- auto,1-manual
fan_status=0


def apply_controller_net_ids(net_ids_by_name: dict) -> None:
    """Populate controller_net_id on each controller in parameter_list from validated config."""
    for device_group in parameter_list:
        for controller in device_group.get("controllers", []):
            ctrl_name = controller.get("controller_name")
            if ctrl_name not in net_ids_by_name:
                raise ConfigError(f"Missing controller_net_id in config for controller '{ctrl_name}'")
            controller["controller_net_id"] = net_ids_by_name[ctrl_name]


apply_controller_net_ids(load_and_validate_config()["plc"]["controllers"])