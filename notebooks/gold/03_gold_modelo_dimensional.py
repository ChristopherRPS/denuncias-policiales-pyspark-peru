# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — Modelo dimensional (star schema)
# MAGIC
# MAGIC Construye `dim_tiempo`, `dim_ubicacion`, `dim_modalidad` y la tabla de
# MAGIC hechos `fct_denuncias` a partir de `silver_denuncias_policiales`.
# MAGIC
# MAGIC **Sobre la granularidad del hecho:** el dataset real de PNP/INEI ya viene
# MAGIC agregado por (año, mes, ubigeo, modalidad) -- no es una denuncia individual
# MAGIC por fila (ver README sección 2 y `docs/architecture.md`). El hecho de
# MAGIC `gold` respeta ese mismo grano: **"cantidad de denuncias de una modalidad,
# MAGIC en un lugar, en un mes"**, con `cantidad` como medida aditiva (suma
# MAGIC correctamente al agregar por cualquier combinación de dimensiones — es un
# MAGIC patrón de "factless fact" clásico en modelado dimensional, no un evento
# MAGIC individual).
# MAGIC
# MAGIC También aquí se documentan y aplican las dos optimizaciones de ejecución
# MAGIC distribuida que vale la pena poder explicar en una entrevista técnica:
# MAGIC **broadcast join** para las dimensiones (chicas) contra el hecho, y
# MAGIC **Z-Ordering** de Delta Lake sobre las columnas por las que más se filtra.

# COMMAND ----------

from pyspark.sql import functions as F

SILVER_TABLE = "silver_denuncias_policiales"

df = spark.table(SILVER_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_tiempo
# MAGIC
# MAGIC Una fila por mes distinto (2018-01 a 2026-07 → ~103 filas). A diferencia
# MAGIC del Proyecto 2 original (padrón de flota, con solo 4 cortes anuales), acá
# MAGIC la granularidad mensual real de 8+ años sí da una dimensión de tiempo con
# MAGIC densidad suficiente para que particionar por ella tenga sentido.

# COMMAND ----------

dim_tiempo = (
    df.select("anio", "mes", "fecha_periodo")
    .distinct()
    .withColumn("trimestre", F.quarter("fecha_periodo"))
    .withColumn("fecha_key", (F.col("anio") * 100 + F.col("mes")).cast("int"))  # yyyyMM
)
dim_tiempo.write.format("delta").mode("overwrite").saveAsTable("dim_tiempo")
print(f"dim_tiempo: {dim_tiempo.count():,} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_ubicacion
# MAGIC
# MAGIC Una fila por ubigeo distinto (~1,839). `ubigeo` ya es una clave natural
# MAGIC estable y siempre no-nula tras el fix de `silver` (padding a 6 dígitos), así
# MAGIC que -- a diferencia de `dim_vehiculo`/`dim_empresa` del proyecto de flota,
# MAGIC donde varios atributos podían venir `null` -- acá no hace falta una clave
# MAGIC hash: el join de `fct_denuncias` contra `ubigeo` directamente es seguro.

# COMMAND ----------

dim_ubicacion = (
    df.select("ubigeo", "departamento", "provincia", "distrito")
    .distinct()
    .withColumn("ubicacion_key", F.monotonically_increasing_id())
)
dim_ubicacion.write.format("delta").mode("overwrite").saveAsTable("dim_ubicacion")
print(f"dim_ubicacion: {dim_ubicacion.count():,} filas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_modalidad

# COMMAND ----------

dim_modalidad = (
    df.select("modalidad")
    .distinct()
    .withColumn("modalidad_key", F.monotonically_increasing_id())
)
dim_modalidad.write.format("delta").mode("overwrite").saveAsTable("dim_modalidad")
print(f"dim_modalidad: {dim_modalidad.count():,} filas")
dim_modalidad.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## fct_denuncias
# MAGIC
# MAGIC `dim_ubicacion` (~1,839 filas) y `dim_modalidad` (7 filas) son órdenes de
# MAGIC magnitud más chicas que el hecho (~369 mil filas) — le pedimos
# MAGIC explícitamente a Spark que las **transmita completas a cada executor**
# MAGIC (`broadcast`) en vez de barajar (`shuffle`) el DataFrame grande para el
# MAGIC join.

# COMMAND ----------

fct_denuncias = (
    df.join(F.broadcast(dim_ubicacion.select("ubigeo", "ubicacion_key")), on="ubigeo")
    .join(F.broadcast(dim_modalidad), on="modalidad")
    .withColumn("fecha_key", (F.col("anio") * 100 + F.col("mes")).cast("int"))
    .select("fecha_key", "ubicacion_key", "modalidad_key", "anio", "cantidad")
)

(
    fct_denuncias.write.format("delta")
    .mode("overwrite")
    .partitionBy("anio")
    .saveAsTable("fct_denuncias")
)
print(f"fct_denuncias: {fct_denuncias.count():,} filas")

# Sanity check: la suma de cantidad en gold debe calzar con silver (ningun
# join debe haber perdido ni duplicado filas).
suma_silver = df.agg(F.sum("cantidad")).collect()[0][0]
suma_gold = fct_denuncias.agg(F.sum("cantidad")).collect()[0][0]
assert suma_silver == suma_gold, f"Descuadre: silver={suma_silver:,} vs gold={suma_gold:,}"
print(f"OK: suma de 'cantidad' cuadra en silver y gold ({suma_gold:,} denuncias representadas)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optimización adicional: Z-Ordering
# MAGIC
# MAGIC `OPTIMIZE ... ZORDER BY` reorganiza los archivos Parquet subyacentes de la
# MAGIC tabla Delta para que las consultas que filtran por estas columnas lean
# MAGIC muchos menos archivos (data skipping). Tiene sentido aplicarlo sobre
# MAGIC columnas de filtro frecuente que **no** son la columna de partición (esa ya
# MAGIC se beneficia de partition pruning por sí sola).

# COMMAND ----------

spark.sql("OPTIMIZE fct_denuncias ZORDER BY (ubicacion_key, modalidad_key)")
print("OK: OPTIMIZE + ZORDER aplicado sobre fct_denuncias")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificación: plan de ejecución
# MAGIC
# MAGIC `explain()` sobre una consulta con relevancia real: denuncias por
# MAGIC **Extorsión** por departamento en 2025 (el aumento de extorsión es un tema
# MAGIC de actualidad en el Perú, así que esta consulta no es solo un ejercicio
# MAGIC técnico) — vale la pena pegar el resultado de esto en el README como
# MAGIC evidencia de que el broadcast join y el partition pruning realmente se
# MAGIC están aplicando (buscar `BroadcastHashJoin` y `PartitionFilters` en el plan
# MAGIC físico).

# COMMAND ----------

df_verificacion = (
    spark.table("fct_denuncias")
    .join(spark.table("dim_ubicacion"), on="ubicacion_key")
    .join(spark.table("dim_modalidad"), on="modalidad_key")
    .filter((F.col("anio") == 2025) & (F.col("modalidad") == "Extorsión"))
    .groupBy("departamento")
    .agg(F.sum("cantidad").alias("denuncias_extorsion_2025"))
    .orderBy(F.desc("denuncias_extorsion_2025"))
    .limit(20)
)

# Resultado esperado (validado localmente contra el 100% de los datos reales,
# ver docs/architecture.md): Lima Metropolitana 11,140 | La Libertad 4,333 |
# Piura 2,791.
df_verificacion.show(20, truncate=False)

# El plan físico (buscar BroadcastHashJoin y PartitionFilters) se imprime
# por separado -- explain() no devuelve el DataFrame, así que si se
# encadena junto con .show() en la misma expresión no se ve el resultado.
df_verificacion.explain(True)
