from datetime import datetime
from airflow import DAG
from apache_airflow_microsoft_fabric_plugin.operators.fabric import FabricRunItemOperator

# Default arguments for all tasks
default_args = {
    'owner': 'retail_project',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 4),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1
}

with DAG(
    dag_id='retail_fabric_pipeline',
    default_args=default_args,
    description='End-to-end Retail Data + ML pipeline in Microsoft Fabric',
    schedule_interval=None,   # manually triggered or set @daily
    catchup=False
) as dag:

    # ---- ETL Notebook ----
    etl_notebook = FabricRunItemOperator(
        task_id='run_etl_notebook',
        fabric_conn_id='fabric_conn',
        workspace_id='07c9281e-fed4-4aa3-aa2f-fb3b5ede90da',
        item_id='8856e277-a4b7-41eb-9824-556b7cb911a5',
        job_type='Notebook',
        wait_for_termination=True
    )

    # ---- ML Notebook 1: Regression ----
    regression_notebook = FabricRunItemOperator(
        task_id='run_regression_notebook',
        fabric_conn_id='fabric_conn',
        workspace_id='07c9281e-fed4-4aa3-aa2f-fb3b5ede90da',
        item_id='99976482-017d-4af8-9720-c453aefb6425',
        job_type='Notebook',
        wait_for_termination=True
    )

    # ---- ML Notebook 2: Clustering ----
    clustering_notebook = FabricRunItemOperator(
        task_id='run_clustering_notebook',
        fabric_conn_id='fabric_conn',
        workspace_id='07c9281e-fed4-4aa3-aa2f-fb3b5ede90da',
        item_id='6c6b7300-dd57-4041-b65f-880f63b4c2d5',
        job_type='Notebook',
        wait_for_termination=True
    )

    # ---- ML Notebook 3: Basket Analysis ----
    basket_notebook = FabricRunItemOperator(
        task_id='run_basket_notebook',
        fabric_conn_id='fabric_conn',
        workspace_id='07c9281e-fed4-4aa3-aa2f-fb3b5ede90da',
        item_id='bcf582fd-23e5-4b53-ac5a-64bf466e1ec3',
        job_type='Notebook',
        wait_for_termination=True
    )

    # ---- Task Order ----
    etl_notebook >> [regression_notebook, clustering_notebook, basket_notebook]
