# -*- coding: utf-8 -*-
"""Captura: Kafka (hn_top_stories) -> Spark Structured Streaming -> JSON por línea.

Lee el tópico desde el inicio, aplica un esquema explícito a cada mensaje,
conserva partición y offset de Kafka (trazabilidad) y escribe micro-lotes
cada 30 s en /opt/output/eventos (volumen persistente del anfitrión).
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, IntegerType, LongType, StringType,
                               StructField, StructType)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "hn_top_stories")
SALIDA = "/opt/output/eventos"
CHECKPOINT = "/opt/output/_checkpoint_eventos"

spark = (SparkSession.builder.appName("HN_Captura")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("id", LongType()),
    StructField("type", StringType()),
    StructField("by", StringType()),
    StructField("title", StringType()),
    StructField("url", StringType()),
    StructField("score", IntegerType()),
    StructField("descendants", IntegerType()),
    StructField("time", LongType()),
    StructField("deleted", BooleanType()),
    StructField("dead", BooleanType()),
    StructField("rank", IntegerType()),
    StructField("ingest_ts", StringType()),
])

entrada = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BROKER)
           .option("subscribe", TOPICO)
           .option("startingOffsets", "earliest")
           .load())

eventos = (entrada
           .select(F.col("partition").alias("kafka_particion"),
                   F.col("offset").alias("kafka_offset"),
                   F.from_json(F.col("value").cast("string"), esquema).alias("h"))
           .select("kafka_particion", "kafka_offset", "h.*")
           .filter(F.col("id").isNotNull()))

consulta = (eventos.writeStream
            .format("json")
            .outputMode("append")
            .option("path", SALIDA)
            .option("checkpointLocation", CHECKPOINT)
            .trigger(processingTime="30 seconds")
            .start())

try:
    consulta.awaitTermination()
finally:
    if consulta.isActive:
        consulta.stop()
    spark.stop()
