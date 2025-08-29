import sys
from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pendulum

sys.path.append("/opt/airflow/scraping-data")

from web_scraping import getCompanies, transformDate, generateDatabase

def fetch_data(**kwargs):
    company_dataframe = getCompanies()
        
    kwargs['ti'].xcom_push(key='company_dataframe', value=company_dataframe)
    
def transform_data(**kwargs):
    company_dataframe = kwargs['ti'].xcom_pull(task_ids='fetch_data', key= 'company_dataframe')
    company_dataframe = transformDate(company_dataframe)
    
    kwargs['ti'].xcom_push(key='company_dataframe', value=company_dataframe)

def insert_data(**kwargs):
    company_dataframe = kwargs['ti'].xcom_pull(task_ids='transform_data', key='company_dataframe')
    company_sql, company_values = generateDatabase('company', company_dataframe)
    
    hook = PostgresHook(postgres_conn_id = 'postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.executemany(company_sql, company_values)
    conn.commit()
    conn.close()
    cursor.close()
    return 'Inserted data successfully'
    
default_args = {
    'owner': 'airflow',
    'start_date': pendulum.now().subtract(days=1),
    'retries': 2,
    'retry_delay':timedelta(minutes=5)    
}

with DAG(
    dag_id = 'company_dag',
    default_args = default_args,
    schedule = "@once",
    template_searchpath=["/opt/airflow/query"],
    catchup = False
) as dag:
    
    fetch_data_task = PythonOperator(
        task_id = 'fetch_data',
        python_callable = fetch_data
    )
    
    transform_data_task = PythonOperator(
        task_id = 'transform_data',
        python_callable = transform_data
    )
    
    create_company_db_task = SQLExecuteQueryOperator(
        task_id = 'create_company_db',
        conn_id = 'postgres_default',
        sql = "create_table.sql"
    )
    
    insert_data_task = PythonOperator(
        task_id = 'insert_data_into_database',
        python_callable = insert_data,
    )

fetch_data_task >> transform_data_task >> create_company_db_task >> insert_data_task