import json
import traceback
from pyspark.sql import SparkSession



KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "weather.transformed"
CHECKPOINT = "C:/tmp/checkpoints/weather_pipeline"

MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_DB = "weather_db"
MYSQL_USER = "root"
MYSQL_PASSWORD = ""





spark = SparkSession.builder.appName("WeatherPipelineFinal").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df_kafka = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

df_json = df_kafka.selectExpr("CAST(value AS STRING) AS json_str")





def safe_float(v):
    try:
        if v is None:
            return None
        return float(str(v).strip())
    except:
        return None


# MySQL Helpers

def mysql_connect(with_db=True):
    import pymysql
    args = {
        "host": MYSQL_HOST,
        "user": MYSQL_USER,
        "password": MYSQL_PASSWORD,
        "port": MYSQL_PORT,
        "autocommit": True
    }
    if with_db:
        args["database"] = MYSQL_DB
    return pymysql.connect(**args)


def get_or_create_station(station_code):
    conn = mysql_connect()
    cur = conn.cursor()

    cur.execute("SELECT id FROM stations WHERE station_code=%s", (station_code,))
    row = cur.fetchone()

    if row:
        cur.close()
        conn.close()
        return row[0]

    cur.execute("INSERT INTO stations (station_code) VALUES (%s)", (station_code,))
    s_id = cur.lastrowid

    cur.close()
    conn.close()
    return s_id


def insert_reading(station_id, event_ts):
    conn = mysql_connect()
    cur = conn.cursor()

    cur.execute("INSERT INTO readings (station_id, event_ts) VALUES (%s,%s)",
                (station_id, event_ts))

    r_id = cur.lastrowid

    cur.close()
    conn.close()
    return r_id


def insert_weather(reading_id, w):
    conn = mysql_connect()
    cur = conn.cursor()

    sql = """
        INSERT INTO weather_data
        (reading_id, temperature, humidity, wind_speed, wind_direction, pressure, precipitation)
        VALUES (%s,%s,%s,%s,%s,%s,%s)
    """

    cur.execute(sql, (
        reading_id,
        w["temperature"], w["humidity"], w["wind_speed"],
        w["wind_direction"], w["pressure"], w["precipitation"]
    ))

    cur.close()
    conn.close()


def insert_air(reading_id, a):
    conn = mysql_connect()
    cur = conn.cursor()

    sql = """
        INSERT INTO air_quality
        (reading_id, pm25, pm10, no2, o3)
        VALUES (%s,%s,%s,%s,%s)
    """

    cur.execute(sql, (
        reading_id,
        a["pm25"], a["pm10"], a["no2"], a["o3"]
    ))

    cur.close()
    conn.close()


def insert_agg(agg):
    conn = mysql_connect()
    cur = conn.cursor()

    sql = """
        INSERT INTO aggs_weather
        (batch_id, avg_temp, min_temp, max_temp,
         avg_humidity, avg_wind_speed, wind_direction_mode,
         avg_pressure, avg_precipitation,
         avg_pm25, avg_pm10, avg_no2, avg_o3, num_rows)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """

    cur.execute(sql, (
        agg["batch_id"],
        agg["avg_temp"], agg["min_temp"], agg["max_temp"],
        agg["avg_humidity"], agg["avg_wind_speed"], agg["wind_direction_mode"],
        agg["avg_pressure"], agg["avg_precipitation"],
        agg["avg_pm25"], agg["avg_pm10"], agg["avg_no2"], agg["avg_o3"],
        agg["num_rows"]
    ))

    cur.close()
    conn.close()


def handle_batch(df, batch_id):
    try:
        rows_count = df.count()
        print(f"\n[INFO] Batch {batch_id} — Rows: {rows_count}")

        if rows_count == 0:
            return

        messages = df.select("json_str").rdd.map(lambda r: r.json_str).collect()

        all_rows = []

        for msg in messages:
            try:
                obj = json.loads(msg)
            except:
                print("[WARN] Bad JSON Skipped")
                continue

            station_code = obj.get("StationID")
            event_ts = obj.get("Timestamp")

            wx = obj.get("Weather", {})
            air = obj.get("Air", {})

            w_temp = safe_float(wx.get("TemperatureC"))
            w_hum = safe_float(wx.get("HumidityPct"))
            w_wind = safe_float(wx.get("WindSpeedMps"))
            w_dir = wx.get("WindDirectionDeg")
            w_pressure = safe_float(wx.get("PressurehPa"))
            w_precip = safe_float(wx.get("Rainmm"))

            a_pm25 = safe_float(air.get("PM25"))
            a_pm10 = safe_float(air.get("PM10"))
            a_no2 = safe_float(air.get("NO2"))
            a_o3 = safe_float(air.get("O3"))

            station_id = get_or_create_station(station_code)
            reading_id = insert_reading(station_id, event_ts)

            insert_weather(reading_id, {
                "temperature": w_temp,
                "humidity": w_hum,
                "wind_speed": w_wind,
                "wind_direction": w_dir,
                "pressure": w_pressure,
                "precipitation": w_precip
            })

            insert_air(reading_id, {
                "pm25": a_pm25,
                "pm10": a_pm10,
                "no2": a_no2,
                "o3": a_o3
            })

            all_rows.append({
                "temp": w_temp,
                "humidity": w_hum,
                "wind": w_wind,
                "wind_dir": w_dir,
                "pressure": w_pressure,
                "precip": w_precip,
                "pm25": a_pm25,
                "pm10": a_pm10,
                "no2": a_no2,
                "o3": a_o3
            })

        temps = [x["temp"] for x in all_rows if x["temp"] is not None]
        hums = [x["humidity"] for x in all_rows if x["humidity"] is not None]
        winds = [x["wind"] for x in all_rows if x["wind"] is not None]
        wdirs = [x["wind_dir"] for x in all_rows if x["wind_dir"]]
        pressures = [x["pressure"] for x in all_rows if x["pressure"]]
        precs = [x["precip"] for x in all_rows if x["precip"]]

        pm25s = [x["pm25"] for x in all_rows if x["pm25"]]
        pm10s = [x["pm10"] for x in all_rows if x["pm10"]]
        no2s = [x["no2"] for x in all_rows if x["no2"]]
        o3s = [x["o3"] for x in all_rows if x["o3"]]

        agg = {
            "batch_id": batch_id,
            "avg_temp": sum(temps)/len(temps) if temps else None,
            "min_temp": min(temps) if temps else None,
            "max_temp": max(temps) if temps else None,

            "avg_humidity": sum(hums)/len(hums) if hums else None,
            "avg_wind_speed": sum(winds)/len(winds) if winds else None,
            "wind_direction_mode": max(set(wdirs), key=wdirs.count) if wdirs else None,

            "avg_pressure": sum(pressures)/len(pressures) if pressures else None,
            "avg_precipitation": sum(precs)/len(precs) if precs else None,

            "avg_pm25": sum(pm25s)/len(pm25s) if pm25s else None,
            "avg_pm10": sum(pm10s)/len(pm10s) if pm10s else None,
            "avg_no2": sum(no2s)/len(no2s) if no2s else None,
            "avg_o3": sum(o3s)/len(o3s) if o3s else None,

            "num_rows": len(all_rows)
        }

        insert_agg(agg)
        print(f"[INFO] Batch {batch_id} aggregated & saved")

    except Exception as e:
        print("[ERROR] Batch Handler Exception:", e)
        traceback.print_exc()



query = df_json.writeStream.foreachBatch(handle_batch) \
    .option("checkpointLocation", CHECKPOINT) \
    .outputMode("append") \
    .start()

print("[STREAM] Weather pipeline started...")
spark.streams.awaitAnyTermination()
