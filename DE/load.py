'''
Load: baca 3 tabel Star Schema (dim_country, dim_year, fact_forest_country_year)
dari folder clean (parquet), lalu simpan ke PostgreSQL via JDBC.
'''
import os
from pathlib import Path
from pyspark.sql import SparkSession

INPUT_DIR = Path('/workspace/data/finalproject/clean') 

TABLES = [
    'dim_country',
    'dim_year',
    'fact_forest_country_year',
]

POSTGRES_URL = (
    f"jdbc:postgresql://{os.getenv('PG_HOST')}:{os.getenv('PG_PORT', '5432')}/{os.getenv('PG_DB')}"
)
POSTGRES_PROPERTIES = {
    'user': os.getenv('PG_USER'), 
    'password': os.getenv('PG_PASSWORD'),
    'driver': 'org.postgresql.Driver',
}


def read_clean(spark):
    '''Baca ketiga tabel parquet hasil tahap transform.'''
    return {name: spark.read.parquet(str(INPUT_DIR / name)) for name in TABLES}


def load(tables):
    '''Simpan setiap tabel ke PostgreSQL dengan mode overwrite.'''
    for name in TABLES:
        df = tables[name]
        df.write.jdbc(
            url=POSTGRES_URL,
            table=name,
            mode='overwrite',
            properties=POSTGRES_PROPERTIES,
        )
        print('dimuat:', name, '| baris:', df.count())


def verify(spark):
    '''Verifikasi hasil load dengan membaca jumlah baris langsung dari PostgreSQL.'''
    for name in TABLES:
        query = f'(SELECT COUNT(*) AS total_rows FROM {name}) AS t'
        count_df = spark.read.jdbc(
            url=POSTGRES_URL,
            table=query,
            properties=POSTGRES_PROPERTIES,
        )
        total_rows = count_df.collect()[0]['total_rows']
        print(f'verifikasi {name}: {total_rows} baris')


if __name__ == '__main__':
    spark = SparkSession.builder.appName('owid-environment-load').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        tables = read_clean(spark)
        load(tables)
        verify(spark)
    finally:
        spark.stop()