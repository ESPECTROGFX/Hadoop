# -*- coding: utf-8 -*-
"""Indicadores HN (Spark por lotes) a partir de los JSON capturados.

1. Limpieza: descarta historias borradas/muertas, tipos distintos de story y
   registros incompletos (y los cuenta).
2. Duplicados: una lectura por (id, ciclo) y versión más reciente por historia
   con row_number() sobre una ventana ordenada por tiempo de ingesta.
3. Indicador 1 - velocidad de puntos: (score_final - score_inicial) / horas observadas.
4. Indicador 2 - impacto por dominio: historias, puntos y comentarios por dominio.
5. Complementos: serie por ciclo y resumen de calidad.
Salida: JSON en /opt/output/indicadores/<nombre>/part-*.json
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, IntegerType, LongType, StringType,
                               StructField, StructType)
from pyspark.sql.window import Window

ORIGEN = "/opt/output/eventos"
DESTINO = "/opt/output/indicadores"
ZONA = "America/Santiago"
MIN_HORAS = 0.25  # observación mínima (15 min) para medir velocidad

spark = (SparkSession.builder.appName("HN_Indicadores")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("kafka_particion", IntegerType()),
    StructField("kafka_offset", LongType()),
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


def hora_local(columna):
    """Timestamp UTC -> texto 'yyyy-MM-dd HH:mm:ss' en hora de Chile (Looker lo lee como fecha)."""
    return F.date_format(F.from_utc_timestamp(columna, ZONA), "yyyy-MM-dd HH:mm:ss")


# ---------- 1. Lectura y limpieza ----------
leidos = spark.read.schema(esquema).json(ORIGEN)
base = leidos.filter(F.col("id").isNotNull() & F.col("ingest_ts").isNotNull())
borrada = F.coalesce(F.col("deleted"), F.lit(False)) | F.coalesce(F.col("dead"), F.lit(False))

validos = (base
           .filter(~borrada)
           .filter(F.col("type") == "story")
           .filter(F.col("score").isNotNull() & F.col("time").isNotNull() & F.col("title").isNotNull())
           .withColumn("descendants", F.coalesce(F.col("descendants"), F.lit(0)))
           .withColumn("ts_ingesta", F.to_timestamp("ingest_ts", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
           .filter(F.col("ts_ingesta").isNotNull())
           .withColumn("dominio_raw",
                       F.regexp_extract(F.lower(F.col("url")), r"^https?://(?:www\.)?([^/:?#]+)", 1))
           .withColumn("dominio",
                       F.when(F.col("url").isNull(), F.lit("news.ycombinator.com"))
                        .when(F.col("dominio_raw") == "", F.lit("(desconocido)"))
                        .otherwise(F.col("dominio_raw")))
           .drop("dominio_raw")
           .cache())

# ---------- 2. Duplicados ----------
lecturas = validos.dropDuplicates(["id", "ingest_ts"]).cache()   # una foto por historia y ciclo

w_ultima = Window.partitionBy("id").orderBy(F.col("ts_ingesta").desc())
w_primera = Window.partitionBy("id").orderBy(F.col("ts_ingesta").asc())
numeradas = (lecturas
             .withColumn("n_ultima", F.row_number().over(w_ultima))
             .withColumn("n_primera", F.row_number().over(w_primera)))

ultima = (numeradas.filter(F.col("n_ultima") == 1)               # versión más reciente
          .select("id", "title", "by", "dominio", "score", "descendants", "rank", "time",
                  F.col("ts_ingesta").alias("ultima_obs"))
          .cache())
primera = (numeradas.filter(F.col("n_primera") == 1)
           .select("id", F.col("score").alias("score_inicial"),
                   F.col("ts_ingesta").alias("primera_obs")))
observaciones = lecturas.groupBy("id").agg(F.count("*").alias("observaciones"))

# ---------- 3. Indicador 1: velocidad de puntos ----------
historias = (ultima.join(primera, "id").join(observaciones, "id")
             .withColumn("horas_observada",
                         (F.unix_timestamp("ultima_obs") - F.unix_timestamp("primera_obs")) / 3600.0)
             .withColumn("puntos_ganados", F.col("score") - F.col("score_inicial")))

ind1 = (historias
        .filter((F.col("observaciones") >= 2) & (F.col("horas_observada") >= MIN_HORAS))
        .withColumn("puntos_por_hora", F.round(F.col("puntos_ganados") / F.col("horas_observada"), 2))
        .withColumn("horas_observada", F.round(F.col("horas_observada"), 2))
        .withColumn("publicada_local", hora_local(F.from_unixtime("time").cast("timestamp")))
        .withColumn("ultima_obs_local", hora_local(F.col("ultima_obs")))
        .withColumn("enlace_hn", F.concat(F.lit("https://news.ycombinator.com/item?id="),
                                          F.col("id").cast("string")))
        .select("id", "title", "by", "dominio",
                F.col("rank").alias("rank_actual"),
                "score_inicial", F.col("score").alias("score_final"), "puntos_ganados",
                F.col("descendants").alias("comentarios"),
                "observaciones", "horas_observada", "puntos_por_hora",
                "publicada_local", "ultima_obs_local", "enlace_hn")
        .orderBy(F.desc("puntos_por_hora")))

# ---------- 4. Indicador 2: impacto por dominio ----------
ind2 = (ultima.groupBy("dominio")
        .agg(F.count("*").alias("historias"),
             F.round(F.avg("score"), 1).alias("puntos_promedio"),
             F.round(F.avg("descendants"), 1).alias("comentarios_promedio"),
             F.sum("score").alias("puntos_totales"),
             F.sum("descendants").alias("comentarios_totales"),
             F.min("rank").alias("mejor_rank"))
        .withColumn("comentarios_por_punto",
                    F.round(F.when(F.col("puntos_totales") > 0,
                                   F.col("comentarios_totales") / F.col("puntos_totales")), 3))
        .orderBy(F.desc("historias"), F.desc("puntos_promedio")))

# ---------- 5. Complementos: serie por ciclo y calidad ----------
serie = (lecturas.groupBy("ts_ingesta")
         .agg(F.count("*").alias("historias_en_top"),
              F.round(F.avg("score"), 1).alias("puntos_promedio_top"),
              F.sum("descendants").alias("comentarios_totales_top"))
         .withColumn("ciclo_local", hora_local(F.col("ts_ingesta")))
         .orderBy("ts_ingesta")
         .select("ciclo_local", "historias_en_top", "puntos_promedio_top", "comentarios_totales_top"))

n_leidos = leidos.count()
n_base = base.count()
n_borradas = base.filter(borrada).count()
n_no_story = base.filter(~borrada & (F.coalesce(F.col("type"), F.lit("")) != "story")).count()
n_validos = validos.count()
n_lecturas = lecturas.count()
calidad = (spark.createDataFrame(
    [(n_leidos, n_leidos - n_base, n_borradas, n_no_story,
      n_base - n_borradas - n_no_story - n_validos, n_validos,
      n_validos - n_lecturas, n_lecturas, ultima.count(),
      lecturas.select("ingest_ts").distinct().count())],
    ["registros_leidos", "sin_id", "borradas_o_muertas", "no_story", "incompletas",
     "registros_validos", "duplicados_en_ciclo", "lecturas_unicas", "historias_unicas", "ciclos"])
    .withColumn("corte_local", hora_local(F.current_timestamp())))

# ---------- 6. Escritura JSON ----------
for nombre, df in [("ind1_velocidad", ind1), ("ind2_dominios", ind2),
                   ("serie_ciclos", serie), ("calidad", calidad)]:
    df.coalesce(1).write.mode("overwrite").json("{}/{}".format(DESTINO, nombre))

print("=== CALIDAD ===")
calidad.show(truncate=False)
print("=== INDICADOR 1: velocidad de puntos (top 10) ===")
ind1.select("title", "dominio", "score_inicial", "score_final",
            "horas_observada", "puntos_por_hora").show(10, truncate=45)
print("=== INDICADOR 2: impacto por dominio (top 10) ===")
ind2.show(10, truncate=False)
spark.stop()
