cat ~/Hadoop/Evaluacion_Kafka_B/procesamiento_spark.py
import json
import os
import time
from datetime import datetime, timezone
import requests
from kafka import KafkaProducer

API_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPIC = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_loly341")
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "15"))

def fetch_stations():
    resp = requests.get(API_URL, timeout=20)
    resp.raise_for_status()
    payload = resp.json()
    stations = payload.get("data", {}).get("stations", [])
    fetch_ts = datetime.now(timezone.utc).isoformat()
    records = []
    for st in stations:
        sid = st.get("station_id")
        if sid is None:
            continue
        records.append({
            "station_id": str(sid),
            "num_bikes_available": int(st.get("num_bikes_available") or 0),
            "num_docks_available": int(st.get("num_docks_available") or 0),
            "last_reported": int(st.get("last_reported") or 0),
            "fetch_timestamp": fetch_ts,
        })
    return records

def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )
    cycle = 0
    print(f"Iniciando productor Citybikes -> topico={TOPIC} broker={BROKER}")
    try:
        while True:
            cycle += 1
            stations = fetch_stations()
            print(f"[Ciclo {cycle}] Estaciones obtenidas desde Citybikes:", len(stations))
            publicados = 0
            for reg in stations:
                futuro = productor.send(TOPIC, key=reg["station_id"], value=reg)
                conf = futuro.get(timeout=15)
                publicados += 1
                if publicados <= 5 or publicados == len(stations):
                    print(
                        f"Publicado: station_id={reg['station_id']} | "
                        f"bikes={reg['num_bikes_available']} | "
                        f"particion={conf.partition} | offset={conf.offset}"
                    )
            productor.flush()
            print(f"[Ciclo {cycle}] Publicacion completada. Total={publicados}\n")
            time.sleep(POLL_SECONDS)
    finally:
        productor.flush()
        productor.close()

if __name__ == "__main__":
    main()
================ PROCESAMIENTO SPARK ================
import json
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType
from pyspark.sql.window import Window

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_loly341")
CHECKPOINT_SINK = os.getenv("SPARK_CHECKPOINT_SINK", "/tmp/checkpoint_bicing_sink_loly341")
RAW_SINK_DIR = os.getenv("SPARK_RAW_SINK", "/tmp/bicing_stream_raw_loly341")
OUTPUT_JSON = os.getenv("OUTPUT_JSON_PATH", "/opt/spark-data/indicadores.json")

spark = (
    SparkSession.builder
    .appName("Evaluacion_Kafka_B_Bicing_Barcelona")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.parquet.compression.codec", "uncompressed")

esquema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True),
    StructField("fetch_timestamp", StringType(), True),
])

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

parsed_stream = (
    raw_stream
    .select(
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.from_json(F.col("value").cast("string"), esquema).alias("data"),
    )
    .select("kafka_partition", "kafka_offset", "data.*")
    .filter(F.col("station_id").isNotNull())
)

print("=== [STREAMING] Leyendo desde Kafka con Structured Streaming ===")
query = (
    parsed_stream.writeStream
    .format("parquet")
    .option("path", RAW_SINK_DIR)
    .option("checkpointLocation", CHECKPOINT_SINK)
    .outputMode("append")
    .start()
)

query.processAllAvailable()
query.awaitTermination(timeout=10)

leidos_df = spark.read.parquet(RAW_SINK_DIR)
print("[STREAMING] Registros acumulados en sink:", leidos_df.count())
query.stop()

w = Window.partitionBy("station_id").orderBy(
    F.col("last_reported").desc(),
    F.col("fetch_timestamp").desc(),
    F.col("kafka_offset").desc(),
)

latest_df = (
    leidos_df
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

agg_row = (
    latest_df.agg(
        F.count("*").alias("total_estaciones"),
        F.sum(F.when(F.col("num_bikes_available") == 0, 1).otherwise(0)).alias("estaciones_sin_bicicletas"),
        F.sum(F.when(F.col("num_bikes_available") > 0, 1).otherwise(0)).alias("estaciones_con_bicicletas"),
    )
    .collect()[0]
)

total_est = int(agg_row["total_estaciones"] or 0)
sin_bici = int(agg_row["estaciones_sin_bicicletas"] or 0)
con_bici = int(agg_row["estaciones_con_bicicletas"] or 0)
fecha_calculo = datetime.utcnow().isoformat() + "Z"
porcentaje = round((float(sin_bici) / float(total_est)) * 100.0, 2) if total_est > 0 else None

resultado = {
    "fecha_calculo": fecha_calculo,
    "total_estaciones": total_est,
    "estaciones_sin_bicicletas": sin_bici,
    "estaciones_con_bicicletas": con_bici,
    "porcentaje_estaciones_sin_bicicletas": porcentaje,
}

print("\n=== [INDICADORES CALCULADOS EN SPARK] ===")
print(json.dumps(resultado, indent=2, ensure_ascii=False))

out_dir = os.path.dirname(OUTPUT_JSON)
if out_dir and not os.path.exists(out_dir):
    os.makedirs(out_dir)
with open(OUTPUT_JSON, "w") as f:
    json.dump(resultado, f, indent=2)
print(); print("JSON guardado en:", OUTPUT_JSON)

spark.stop()
root@ip-172-31-74-131:~/Hadoop/Evaluacion_Kafka_B# cat ~/Hadoop/Evaluacion_Kafka_B/productor_citybikes.py
import json
import os
import time
from datetime import datetime, timezone
import requests
from kafka import KafkaProducer

API_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPIC = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_loly341")
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "15"))

def fetch_stations():
    resp = requests.get(API_URL, timeout=20)
    resp.raise_for_status()
    payload = resp.json()
    stations = payload.get("data", {}).get("stations", [])
    fetch_ts = datetime.now(timezone.utc).isoformat()
    records = []
    for st in stations:
        sid = st.get("station_id")
        if sid is None:
            continue
        records.append({
            "station_id": str(sid),
            "num_bikes_available": int(st.get("num_bikes_available") or 0),
            "num_docks_available": int(st.get("num_docks_available") or 0),
            "last_reported": int(st.get("last_reported") or 0),
            "fetch_timestamp": fetch_ts,
        })
    return records

def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )
    cycle = 0
    print(f"Iniciando productor Citybikes -> topico={TOPIC} broker={BROKER}")
    try:
        while True:
            cycle += 1
            stations = fetch_stations()
            print(f"[Ciclo {cycle}] Estaciones obtenidas desde Citybikes:", len(stations))
            publicados = 0
            for reg in stations:
                futuro = productor.send(TOPIC, key=reg["station_id"], value=reg)
                conf = futuro.get(timeout=15)
                publicados += 1
                if publicados <= 5 or publicados == len(stations):
                    print(
                        f"Publicado: station_id={reg['station_id']} | "
                        f"bikes={reg['num_bikes_available']} | "
                        f"particion={conf.partition} | offset={conf.offset}"
                    )
            productor.flush()
            print(f"[Ciclo {cycle}] Publicacion completada. Total={publicados}\n")
            time.sleep(POLL_SECONDS)
    finally:
        productor.flush()
        productor.close()

if __name__ == "__main__":
    main()
