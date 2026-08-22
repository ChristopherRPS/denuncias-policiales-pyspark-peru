# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Limpieza, tipado y particionamiento
# MAGIC
# MAGIC Lee `bronze_denuncias_policiales`, renombra columnas a nombres canónicos,
# MAGIC tipa año/mes/cantidad, corrige 2 problemas de calidad de dato reales
# MAGIC (detallados abajo, encontrados perfilando el CSV real, no hipotéticos),
# MAGIC agrega duplicados, y escribe la tabla `silver` **particionada por `anio`**
# MAGIC — la decisión de particionamiento que se documenta y justifica en
# MAGIC `docs/architecture.md`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_TABLE = "bronze_denuncias_policiales"
SILVER_TABLE = "silver_denuncias_policiales"

df = spark.table(BRONZE_TABLE)

COLUMN_MAPPING = {
    "ANIO": "anio_raw",
    "MES": "mes_raw",
    "DPTO_HECHO_NEW": "departamento_raw",
    "PROV_HECHO": "provincia_raw",
    "DIST_HECHO": "distrito_raw",
    "UBIGEO_HECHO": "ubigeo_raw",
    "P_MODALIDADES": "modalidad",
    "cantidad": "cantidad_raw",
}
for original, canonico in COLUMN_MAPPING.items():
    if original in df.columns:
        df = df.withColumnRenamed(original, canonico)
    else:
        print(f"AVISO: columna '{original}' no encontrada en bronze -- revisar COLUMN_MAPPING")

df = (
    df.withColumn("anio", F.col("anio_raw").cast("int"))
    .withColumn("mes", F.col("mes_raw").cast("int"))
    .withColumn("cantidad", F.col("cantidad_raw").cast("int"))
    # Bug real #1: UBIGEO_HECHO llega como numerico en el CSV fuente, asi que
    # los ubigeos de departamentos 01-09 (Amazonas, Ancash, Apurimac,
    # Arequipa, Ayacucho, Cajamarca, Cusco, Huancavelica, Huanuco) pierden el
    # cero inicial -- "010101" llega como "10101" (5 digitos en vez de 6). Se
    # detecto perfilando el CSV real: 887 de 1,839 ubigeos distintos (~48%)
    # tenian solo 5 digitos. Sin este fix, un join contra cualquier catalogo
    # INEI de ubigeos reales fallaria para casi la mitad de las filas.
    .withColumn("ubigeo", F.lpad(F.col("ubigeo_raw"), 6, "0"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bug real #2: departamento/provincia/distrito inconsistentes para el mismo UBIGEO
# MAGIC
# MAGIC El mismo `UBIGEO_HECHO` (código geográfico único e inmutable del INEI)
# MAGIC aparece con **más de un nombre de provincia** en distintas filas del CSV
# MAGIC real -- ej. el ubigeo `160801` aparece unas veces con `PROV_HECHO =
# MAGIC "MAYNAS"` y otras con `PROV_HECHO = "PUTUMAYO"` (la provincia de Putumayo
# MAGIC se creó en 2014 separándose de Maynas; el reporte de PNP/INEI no
# MAGIC reetiquetó de forma consistente los períodos anteriores al cambio). Como el
# MAGIC ubigeo es el identificador estable y el nombre de provincia no lo es, se
# MAGIC deriva **un nombre canónico por ubigeo** (el más frecuente en todo el
# MAGIC dataset) en vez de confiar en el texto libre de cada fila -- así
# MAGIC `dim_ubicacion` en `gold` no termina con el mismo lugar duplicado bajo dos
# MAGIC nombres de provincia distintos.

# COMMAND ----------

ubigeo_moda_window = Window.partitionBy("ubigeo").orderBy(F.desc("conteo"))

geografia_canonica = (
    df.groupBy("ubigeo", "departamento_raw", "provincia_raw", "distrito_raw")
    .agg(F.count("*").alias("conteo"))
    .withColumn("rn", F.row_number().over(ubigeo_moda_window))
    .filter(F.col("rn") == 1)
    .select(
        "ubigeo",
        F.col("departamento_raw").alias("departamento"),
        F.col("provincia_raw").alias("provincia"),
        F.col("distrito_raw").alias("distrito"),
    )
)
print(f"ubigeos distintos: {geografia_canonica.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agregación de duplicados
# MAGIC
# MAGIC El grano del dataset es (año, mes, ubigeo, modalidad) -- como es un
# MAGIC **conteo**, no un evento individual, dos filas con la misma clave no son
# MAGIC "duplicadas para descartar" sino dos reportes parciales del mismo período
# MAGIC que hay que **sumar** (perder una de las dos subestimaría el conteo real).
# MAGIC Se encontró 1 caso real de esto en el CSV (`2024-12`, ubigeo `160801`,
# MAGIC modalidad "Violencia contra la mujer e integrantes", repetido 2 veces).

# COMMAND ----------

total_antes = df.count()
df = (
    df.filter(
        F.col("anio").isNotNull()
        & F.col("mes").isNotNull()
        & F.col("ubigeo").isNotNull()
        & F.col("modalidad").isNotNull()
        & F.col("cantidad").isNotNull()
    )
    .groupBy("anio", "mes", "ubigeo", "modalidad")
    .agg(F.sum("cantidad").alias("cantidad"))
)
print(f"Filas antes de agregar: {total_antes:,} -> filas después de agregar duplicados: {df.count():,}")

df = (
    df.join(F.broadcast(geografia_canonica), on="ubigeo", how="left")
    .withColumn("fecha_periodo", F.make_date(F.col("anio"), F.col("mes"), F.lit(1)))
)

print(f"Filas finales en silver: {df.count():,}")
df.printSchema()

# COMMAND ----------

(
    df.write.format("delta")
    .mode("overwrite")
    .partitionBy("anio")
    .saveAsTable(SILVER_TABLE)
)

print(f"OK: tabla Delta '{SILVER_TABLE}' escrita, particionada por anio")
