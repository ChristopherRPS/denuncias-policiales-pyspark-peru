"""
DAG de referencia -- documenta como se orquestaria este mismo pipeline
(bronze -> silver -> gold) con Airflow en un entorno productivo con
Databricks pago (Jobs API / clusters con acceso completo), en vez del
Databricks Workflow nativo que se usa de verdad en este proyecto.

NO se ejecuta como parte de este repo: Databricks Free Edition no expone
las APIs a nivel de cuenta que el DatabricksSubmitRunOperator necesita
para autenticar llamadas externas (ver README, seccion 5, y
docs/architecture.md para el detalle de esta decision).

Se deja aqui como evidencia de que se sabe modelar la misma orquestacion
con Airflow -- el patron (task por capa, dependencias explicitas,
reintentos, programacion) es identico al que ya se usa en el DAG de
churn-telecom y en el de bcrp-elt-azure, solo que aqui el operador
apunta a un job de Databricks en vez de a `dbt run`.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

default_args = {
    "owner": "christopher",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

# En un entorno pago, esta connection_id apuntaria a un workspace de
# Databricks con un Personal Access Token con permisos de Jobs API,
# configurado en Airflow > Admin > Connections.
DATABRICKS_CONN_ID = "databricks_default"

NEW_CLUSTER = {
    "spark_version": "15.4.x-scala2.12",
    "node_type_id": "Standard_DS3_v2",
    "num_workers": 2,
}

with DAG(
    dag_id="denuncias_policiales_pyspark_pipeline",
    description="Bronze -> Silver -> Gold de Denuncias Policiales (PNP) sobre Databricks (referencia)",
    default_args=default_args,
    schedule="@monthly",  # el dataset real se actualiza mensualmente
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["pyspark", "databricks", "delta-lake", "portafolio"],
) as dag:

    bronze = DatabricksSubmitRunOperator(
        task_id="bronze_ingesta",
        databricks_conn_id=DATABRICKS_CONN_ID,
        new_cluster=NEW_CLUSTER,
        notebook_task={"notebook_path": "/Repos/denuncias-policiales/notebooks/bronze/01_bronze_ingesta"},
    )

    silver = DatabricksSubmitRunOperator(
        task_id="silver_limpieza",
        databricks_conn_id=DATABRICKS_CONN_ID,
        new_cluster=NEW_CLUSTER,
        notebook_task={"notebook_path": "/Repos/denuncias-policiales/notebooks/silver/02_silver_limpieza"},
    )

    gold = DatabricksSubmitRunOperator(
        task_id="gold_modelo_dimensional",
        databricks_conn_id=DATABRICKS_CONN_ID,
        new_cluster=NEW_CLUSTER,
        notebook_task={"notebook_path": "/Repos/denuncias-policiales/notebooks/gold/03_gold_modelo_dimensional"},
    )

    bronze >> silver >> gold
