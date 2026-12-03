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
