'''
ETL OWID Forest & Environment dengan PySpark, Great Expectations, & PostgreSQL.

    extract  >>  transform  >>  load

- extract   : unduh 8 CSV OWID & snake_case -> data/finalproject/staging
- transform : Spark cleaning, 3 tabel Star Schema (2019-2024), & validasi GX -> data/finalproject/clean
- load      : PySpark JDBC -> PostgreSQL (dim_country, dim_year, fact_forest_country_year)

Setiap run, validasi GX bertindak sebagai fail-fast gate sebelum load menimpa (overwrite)
ketiga tabel lalu memverifikasi jumlah baris.
'''
from datetime import datetime, timedelta
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

SCRIPTS = '/workspace/scripts/finalproject'

default_args = {
    'owner': 'rzdioo',                    # sesuaikan dengan nama owner Anda
    'retries': 2,                         # request ke API/URL OWID kadang timeout
    'retry_delay': timedelta(seconds=20),
}

with DAG(
    dag_id='finalproject_etl_neon3',
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule='@yearly',                   # sesuaikan jadwal cron 
    catchup=False,
    max_active_runs=1,                    # hindari 2 Spark job bersamaan di laptop
) as dag:

    extract = BashOperator(task_id='extract', bash_command=f'python {SCRIPTS}/extract.py')
    transform = BashOperator(task_id='transform', bash_command=f'python {SCRIPTS}/transform.py')
    load = BashOperator(task_id='load', bash_command=f'python {SCRIPTS}/load_neon.py',retries=2, retry_delay=timedelta(seconds=15))

    extract >> transform >> load