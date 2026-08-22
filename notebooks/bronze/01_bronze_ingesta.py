# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — Ingesta de Denuncias Policiales (PNP)
# MAGIC
# MAGIC Lee el CSV real de denuncias policiales (PNP/INEI, subido manualmente al
# MAGIC workspace — ver README sección 2) y lo escribe tal cual llega en una tabla
# MAGIC Delta `bronze`, todo como `string`, sin tipar todavía — eso es trabajo de la
# MAGIC capa `silver`.
# MAGIC
# MAGIC **Sobre la granularidad de este dataset (ver README sección 2 y
# MAGIC `docs/architecture.md`):** cada fila **no** es una denuncia individual — es
# MAGIC un **conteo de denuncias agregado** por (año, mes, departamento, provincia,
# MAGIC distrito, modalidad), tal como lo publica PNP/INEI (probablemente por
# MAGIC confidencialidad de datos policiales a nivel de caso). El dataset
# MAGIC representa ~7.36 millones de denuncias individuales, resumidas en ~369 mil
# MAGIC filas.
# MAGIC
# MAGIC Agrega columnas de trazabilidad: `_source_file` y `_ingested_at`.

# COMMAND ----------

from pyspark.sql import functions as F

# AJUSTAR: ruta real donde subiste el CSV en tu workspace (Workspace > Add
# data > Upload files te da una ruta bajo /Volumes/... o /FileStore/...)
RAW_PATH = "/Volumes/workspace/default/denuncias_policiales_raw/"
RAW_FILENAME = "DATASET_Denuncias_Policiales_Ene 2018 a Julio 2026.csv"
BRONZE_TABLE = "bronze_denuncias_policiales"

# COMMAND ----------

# El CSV real usa coma como separador (con todos los valores entre comillas
# dobles) y viene en UTF-8 -- a diferencia del dataset del Proyecto 2 original
# (flota MTC), aquí es una sola fuente, así que no hace falta unionByName ni
# manejar encodings mixtos.
df_bronze = (
    spark.read.option("header", True)
    .option("sep", ",")
    .option("quote", '"')
    .option("inferSchema", False)
    .csv(RAW_PATH + RAW_FILENAME)
)

for c in df_bronze.columns:
    df_bronze = df_bronze.withColumn(c, F.col(c).cast("string"))

df_bronze = (
    # Nota: F.input_file_name() esta deprecada en Unity Catalog (Databricks
    # Free Edition corre sobre UC por defecto) -- da el error real
    # "input_file_name are not supported in Unity Catalog. Please use
    # _metadata.file_path instead" (SQLSTATE 0AKUC). Se usa la columna
    # oculta _metadata.file_path, el reemplazo recomendado por Databricks.
    df_bronze.withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

print(f"Filas leidas: {df_bronze.count():,}")
df_bronze.printSchema()
df_bronze.show(5, truncate=60)

# COMMAND ----------

(
    df_bronze.write.format("delta")
    .mode("overwrite")
    .saveAsTable(BRONZE_TABLE)
)

print(f"OK: tabla Delta '{BRONZE_TABLE}' escrita con {df_bronze.count():,} filas")
