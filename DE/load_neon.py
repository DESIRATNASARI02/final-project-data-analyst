# Neon
'''
Load: baca 3 tabel Star Schema (dim_country, dim_year, fact_forest_country_year)
dari folder clean (parquet), lalu simpan ke NeonDB (PostgreSQL) via JDBC.
'''
import os
from pathlib import Path
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# Otomatis membaca .env di folder yang sama dengan load.py
ENV_PATH = Path(__file__).resolve().parent / '.env'
load_dotenv(dotenv_path=ENV_PATH)

INPUT_DIR = Path('/workspace/data/finalproject/clean')

TABLES = [
    'dim_country',
    'dim_year',
    'fact_forest_country_year',
]

NEON_URL = (
    f"jdbc:postgresql://{os.getenv('NEON_HOST')}:{os.getenv('NEON_PORT', '5432')}"
    f"/{os.getenv('NEON_DB')}?sslmode=require&connectTimeout=30"
)

NEON_PROPERTIES = {
    'user': os.getenv('NEON_USER'),
    'password': os.getenv('NEON_PASSWORD'),
    'driver': 'org.postgresql.Driver',
}

def read_clean(spark):
    '''Baca ketiga tabel parquet hasil tahap transform.'''
    return {name: spark.read.parquet(str(INPUT_DIR / name)) for name in TABLES}


def load(tables):
    '''Simpan setiap tabel ke NeonDB dengan mode overwrite.'''
    for name in TABLES:
        df = tables[name]
        df.write.jdbc(
            url=NEON_URL,
            table=name,
            mode='overwrite',
            properties=NEON_PROPERTIES,
        )
        print('dimuat ke NeonDB:', name, '| baris:', df.count())


def verify(spark):
    '''Verifikasi hasil load dengan membaca jumlah baris langsung dari NeonDB.'''
    for name in TABLES:
        query = f'(SELECT COUNT(*) AS total_rows FROM {name}) AS t'
        count_df = spark.read.jdbc(
            url=NEON_URL,
            table=query,
            properties=NEON_PROPERTIES,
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