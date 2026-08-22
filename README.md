# Procesamiento Distribuido de Denuncias Policiales (Perú) — PySpark + Delta Lake

Pipeline de datos a escala que procesa ~369 mil registros reales (7.36 millones de denuncias representadas) de **Denuncias Policiales de la PNP**, publicados en la Plataforma Nacional de Datos Abiertos del Perú, con **PySpark** sobre **Delta Lake** en **Databricks Free Edition**, arquitectura bronze/silver/gold y particionamiento explícito para procesamiento distribuido.

**Estado actual: desplegado y corrido de punta a punta en Databricks Free Edition — ver sección 7 (Estado del proyecto / TODO).**

## 1. Arquitectura

```mermaid
flowchart LR
    A[PNP / Plataforma de Datos Abiertos] -->|descarga manual, navegador| B[(data raw - 1 CSV)]
    B -->|subida manual a Databricks| C[(bronze - Delta, tal cual llega)]
    C -->|PySpark, limpieza y tipado| D[(silver - Delta, particionado por anio)]
    D -->|PySpark, modelo dimensional| E[(gold - Delta, star schema)]

    subgraph FUENTE[Fuente real]
        A
    end

    subgraph LOCAL[Maquina local]
        B
    end

    subgraph DATABRICKS[Databricks Free Edition]
        C
        D
        E
        WF[Databricks Workflow]
    end

    WF -.orquesta.-> C
    WF -.orquesta.-> D
    WF -.orquesta.-> E
```

**Por qué la descarga es local y no dentro de un notebook de Databricks:** el compute serverless de Databricks Free Edition solo tiene salida a internet habilitada hacia una lista de dominios aprobados por Databricks — no incluye portales de datos abiertos de terceros como `datosabiertos.gob.pe`. El patrón correcto (y el que usan la mayoría de pipelines reales cuando la fuente no es una API/cloud storage soportada) es descargar localmente y subir el resultado al workspace.

## 2. Fuente de datos

**Denuncias Policiales (PNP)** — dataset consolidado enero 2018 a julio 2026, publicado en la Plataforma Nacional de Datos Abiertos del Perú: https://www.datosabiertos.gob.pe/dataset/denuncias-policiales

| | |
|---|---|
| Filas reales | 369,100 |
| Denuncias individuales representadas (`SUM(cantidad)`) | 7,359,931 |
| Cobertura temporal | Enero 2018 – Julio 2026 (103 meses) |
| Modalidades | Estafa, Extorsión, Hurto, Otros, Robo, Secuestro, Violencia contra la mujer e integrantes |
| Departamentos | 26 |
| Encoding / separador | UTF-8, coma |

**Sobre qué es realmente este dato (importante):** cada fila **no es una denuncia individual** — es un **conteo agregado** por (año, mes, departamento, provincia, distrito, modalidad), tal como lo publica PNP/INEI, casi seguro por confidencialidad de datos policiales a nivel de caso. Antes de llegar a este dataset evalué otras 4 fuentes reales del portal peruano de datos abiertos (ver `docs/architecture.md`, sección "Por qué este dataset y no otro"), incluyendo una con granularidad de evento real que descarté por motivos de privacidad (datos nominales de salud). Este es el mejor balance real disponible entre volumen y densidad temporal que encontré en datos abiertos del Perú.

**Dos problemas de calidad de dato reales, encontrados perfilando el CSV** (no hipotéticos — ver `notebooks/silver/02_silver_limpieza.py` para el fix de cada uno):

1. **`UBIGEO_HECHO` pierde el cero inicial en 142,979 de las 369,100 filas (~39%).** El campo llega numérico en el CSV fuente, así que los ubigeos de departamentos 01-09 (Amazonas, Áncash, Apurímac, Arequipa, Ayacucho, Cajamarca, Cusco, Huancavelica, Huánuco) quedan con 5 dígitos en vez de 6 (`"10101"` en vez de `"010101"`). Sin corregirlo, cualquier join contra un catálogo real de ubigeos del INEI fallaría para más de un tercio de las filas.
2. **El mismo ubigeo aparece con más de un nombre de provincia.** Ej. el ubigeo `160801` aparece unas filas con `PROV_HECHO = "MAYNAS"` y otras con `"PUTUMAYO"` (la provincia de Putumayo se creó en 2014 separándose de Maynas; PNP/INEI no reetiquetó de forma retroactiva los períodos anteriores). Se resuelve derivando el nombre canónico por ubigeo (el más frecuente en todo el dataset) en vez de confiar en el texto libre de cada fila.


## 3. Capas del pipeline

| Capa | Contenido | Formato |
|---|---|---|
| `bronze` | El CSV original tal como llega, sin transformar valores — solo con `_source_file`/`_ingested_at` para trazabilidad | Tabla Delta |
| `silver` | Ubigeo corregido (padding a 6 dígitos), geografía canónica derivada por ubigeo, año/mes/cantidad tipados, duplicados **sumados** (no descartados — es un conteo, no un evento), particionado por `anio` | Tabla Delta particionada |
| `gold` | Modelo dimensional: `fct_denuncias` (una fila = cantidad de denuncias de una modalidad, en un lugar, en un mes) + `dim_tiempo` + `dim_ubicacion` + `dim_modalidad` | Tablas Delta |

**Evidencia del Workflow corriendo en Databricks (3/3 corridas exitosas):**

<img width="1225" height="859" alt="image" src="https://github.com/user-attachments/assets/5edfc1b2-cc51-43c1-878d-4e88e66b44bf" />


## 4. Stack

- **Procesamiento:** PySpark (DataFrame API) sobre Databricks Free Edition (compute serverless)
- **Formato de tablas:** Delta Lake (ACID, versionado, particionamiento, Z-Ordering)
- **Orquestación:** Databricks Workflow nativo (3 tareas encadenadas: bronze → silver → gold)
- **Ingesta local:** Python (`requests`) para perfilar el CSV del PNP
- **CI:** GitHub Actions — lint de los notebooks/scripts Python en cada cambio (sin ejecutar contra Databricks, que requiere credenciales)

## 5. Decisión de diseño: por qué Databricks Workflows y no Airflow externo

El roadmap original de este proyecto contemplaba Airflow como orquestador (igual que en mis otros proyectos). Antes de construir sobre ese supuesto, investigué las restricciones reales de Databricks Free Edition (la edición gratuita, que reemplazó a la antigua "Community Edition" retirada en 2025) y encontré dos restricciones que hacen inviable un Airflow externo disparando jobs por API:

- Es un entorno **solo serverless**, sin clústeres configurables — no hay un endpoint de clúster persistente al que apuntar desde afuera.
- **Sin acceso a las APIs a nivel de cuenta** ("No access to the account console or account-level APIs"), lo que deja en duda si un token personal puede autenticar llamadas externas de forma confiable vía la API REST estándar que usa el operador de Airflow para Databricks.

En vez de perseguir una integración externa poco documentada y probablemente inestable en la capa gratuita, uso **Databricks Workflows** — el orquestador nativo de Databricks, con el mismo concepto de tareas encadenadas con dependencias, reintentos y programación (cron) que ofrecería Airflow, pero soportado de forma nativa y sin depender de acceso a API restringido. Dejo además un DAG de Airflow de referencia (`airflow_dag_reference/dag_denuncias_policiales.py`, no ejecutado) documentando cómo se vería la misma orquestación en un entorno productivo con Airflow real — para que el conocimiento de Airflow siga siendo demostrable en el repo, con honestidad sobre qué corre de verdad y qué es documentación de referencia.

## 6. Cómo correrlo

```bash
# 1. Descarga manualmente el CSV desde el portal (ver seccion 2 para el link)
#    y colocalo en data/raw/

# 2. Perfila el archivo para confirmar que el esquema no cambio
pip install -r requirements.txt
python ingestion/download_pnp_dataset.py --profile-only

# 3. Sube el CSV a tu workspace de Databricks Free Edition
#    (Workspace > Add data > Upload files, o a un Volume)

# 4. Importa los notebooks de notebooks/bronze, notebooks/silver, notebooks/gold
#    a tu workspace de Databricks

# 5. Crea un Databricks Workflow con 3 tareas encadenadas (bronze -> silver -> gold)
#    (ver docs/despliegue_databricks.md para el paso a paso con capturas)
```

## 7. Estado del proyecto / TODO

- [x] Investigación y comparación de 5 datasets reales de datos abiertos del Perú (ver `docs/architecture.md`)
- [x] Decisión de arquitectura adaptada a las restricciones de Databricks Free Edition
- [x] Script de perfilado de datos (`ingestion/download_pnp_dataset.py`)
- [x] Esquema real confirmado contra el CSV real (369,100 filas)
- [x] Notebook bronze (ingesta cruda)
- [x] Notebook silver (limpieza, 2 bugs reales corregidos, agregación de duplicados, particionamiento)
- [x] Notebook gold (modelo dimensional: `fct_denuncias` + 3 dimensiones)
- [x] Lógica de bronze/silver/gold validada localmente contra el 100% de los datos reales (PySpark + Parquet, ver `docs/architecture.md`)
- [x] Databricks Workflow configurado y corrido de punta a punta contra Databricks real (`denuncias_policiales_pyspark_pipeline`, 3/3 corridas exitosas)
- [x] Capturas del pipeline corriendo en Databricks para el README y el portafolio
- [x] CI en GitHub Actions (lint)
- [x] DAG de Airflow de referencia documentado

## 8. Estructura del repo

```
.
├── ingestion/                      # download_pnp_dataset.py (local, fuera de Databricks)
├── data/raw/                       # CSV descargado (no se versiona el contenido, solo .gitkeep)
├── notebooks/
│   ├── bronze/                     # ingesta cruda
│   ├── silver/                     # limpieza, tipado, particionamiento
│   └── gold/                       # modelo dimensional (star schema)
├── airflow_dag_reference/          # DAG de referencia, no ejecutado (ver seccion 5)
├── docs/                           # decisiones de diseño, guia de despliegue, capturas
└── .github/workflows/              # CI (lint)
```
