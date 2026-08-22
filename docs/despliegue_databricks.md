# Cómo desplegar en Databricks Free Edition

**Nota:** esta guía se escribió antes de correr el flujo contra tu cuenta real de Databricks — los nombres exactos de menú pueden variar levemente según la versión de la UI. La vamos a confirmar y ajustar juntos, captura a captura, igual que hicimos con la conexión de DBeaver en el Proyecto 1.

## 1. Crear tu cuenta

1. Ve a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) y regístrate (con Google, Microsoft o email + OTP).
2. Al entrar, verás el workspace vacío — un compute serverless ya viene disponible por defecto, no hay que crear un clúster manualmente.

## 2. Subir los datos

1. Ten el CSV real de Denuncias Policiales descargado localmente (`DATASET_Denuncias_Policiales_Ene 2018 a Julio 2026.csv` — ver README, sección 2 y 6). Opcionalmente corre `python ingestion/download_pnp_dataset.py --profile-only --dir "ruta/a/tu/carpeta"` para confirmar que el perfil (columnas, encoding) sigue calzando con lo que esperan los notebooks.
2. En el workspace de Databricks: menú lateral **Catalog** (o **Data**) → **Add data** / **Create table** → **Upload files** → arrastra el CSV.
3. Anota la ruta donde quedó (normalmente algo bajo `/Volumes/workspace/default/...` o `/FileStore/...`) — la vas a necesitar para `RAW_PATH` en el notebook bronze.

## 3. Importar los notebooks

1. Menú lateral **Workspace** → tu carpeta de usuario → clic derecho → **Import**.
2. Sube los tres archivos de `notebooks/bronze/`, `notebooks/silver/`, `notebooks/gold/` (Databricks detecta el formato "Databricks notebook source" automáticamente).
3. Abre el notebook bronze y ajusta `RAW_PATH` (y `RAW_FILENAME` si subiste el CSV con otro nombre) con la ruta real del paso 2.

## 4. Verificar el mapeo de columnas

1. Corre manualmente el notebook bronze una vez (botón **Run all**) y revisa `df_bronze.printSchema()` / `.show()`. `COLUMN_MAPPING` en el notebook silver ya está confirmado contra el CSV real (369,100 filas) — este paso es solo para confirmar que tu subida a Databricks no alteró encabezados/encoding (ej. si el portal cambia el nombre de columna en una actualización futura del dataset).
2. Si algo no calza, ajusta `COLUMN_MAPPING` en el notebook silver con los nombres reales que veas.

## 5. Crear el Databricks Workflow

1. Menú lateral **Workflows** → **Create Job**.
2. Tarea 1: `bronze_ingesta` → tipo Notebook → selecciona el notebook bronze.
3. Tarea 2: `silver_limpieza` → notebook silver → en **Depends on**, selecciona `bronze_ingesta`.
4. Tarea 3: `gold_modelo_dimensional` → notebook gold → **Depends on**: `silver_limpieza`.
5. (Opcional) En **Schedule**, configura una corrida mensual (`0 0 1 * ?` o el equivalente en la UI de cron simplificado) — coherente con que la fuente real se actualiza mensualmente.
6. **Run now** para probar el flujo completo de punta a punta.

## 6. Verificar resultados

1. En **Catalog**, busca las tablas `bronze_denuncias_policiales`, `silver_denuncias_policiales`, `dim_tiempo`, `dim_ubicacion`, `dim_modalidad`, `fct_denuncias`.
2. Abre una y usa la pestaña **Sample Data** para ver filas — esta es la captura equivalente a la que tomamos con DBeaver en el Proyecto 1.
3. Corre la consulta de ejemplo del notebook gold (denuncias por Extorsión por departamento en 2025) y captura el resultado + el plan de ejecución (`explain(True)`) como evidencia de las optimizaciones aplicadas. La validación local (ver `docs/architecture.md`) ya dio: Lima Metropolitana (11,140), La Libertad (4,333) y Piura (2,791) como los 3 departamentos con más denuncias de extorsión en 2025 — confirmar que Databricks reproduce estos mismos números es una buena señal de que el pipeline corrió bien de punta a punta.
