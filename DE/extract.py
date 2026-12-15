'''
Extract: unduh file CSV mentah dari URL Our World in Data ke folder raw,
baca menggunakan PySpark, ubah nama kolom ke snake_case, lalu simpan sebagai parquet.
'''
from pathlib import Path
import re
import requests
from pyspark.sql import SparkSession

RAW_DIR = Path('/workspace/data/finalproject/raw')
STAGING_DIR = Path('/workspace/data/finalproject/staging')

URLS = {
    'tree_cover_loss_driven': 'https://ourworldindata.org/grapher/tree-cover-loss-by-dominant-driver.csv?v=1&csvType=full&useColumnShortNames=true',
    'carbon_tax': 'https://ourworldindata.org/grapher/carbon-tax-instruments.csv?v=1&csvType=full&useColumnShortNames=true',
    'forest_share': 'https://ourworldindata.org/grapher/forest-area-as-share-of-land-area.csv?v=1&csvType=full&useColumnShortNames=true',
    'land_area': 'https://ourworldindata.org/grapher/land-area-hectares.csv?v=1&csvType=full&useColumnShortNames=true',
    'net_zero': 'https://ourworldindata.org/grapher/net-zero-target-set.csv?v=1&csvType=full&useColumnShortNames=true',
    'protected_area': 'https://ourworldindata.org/grapher/terrestrial-protected-areas.csv?v=1&csvType=full&useColumnShortNames=true',
    'oda_biodiversity': 'https://ourworldindata.org/grapher/total-oda-for-biodiversity-by-recipient.csv?v=1&csvType=full&useColumnShortNames=true',
    'tree_cover_loss': 'https://ourworldindata.org/grapher/tree-cover-loss.csv?v=1&csvType=full&useColumnShortNames=true',
}

HEADERS = {'User-Agent': 'Our World In Data data fetch/1.0'}


def download_csv(name, url):
    '''Unduh CSV dari URL dengan header User-Agent ke folder raw.'''
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    raw_path = RAW_DIR / f'{name}.csv'

    response = requests.get(url, headers=HEADERS, timeout=60)
    response.raise_for_status()
    raw_path.write_bytes(response.content)
    return raw_path


def read_csv(spark, file_path):
    '''Baca file CSV mentah menjadi Spark DataFrame.'''
    return spark.read.csv(str(file_path), header=True, inferSchema=True, escape='"')


def to_snake_case(df):
    '''Ubah nama kolom ke snake_case agar bersih saat disimpan ke parquet.'''
    new_names = [
        re.sub(r'[^a-z0-9]+', '_', str(c).strip().lower()).strip('_')
        for c in df.columns
    ]
    return df.toDF(*new_names)


def extract(spark):
    '''Unduh seluruh dataset dari URL dan baca ke Spark DataFrame.'''
    dfs = {}
    for name, url in URLS.items():
        raw_path = download_csv(name, url)
        df = read_csv(spark, raw_path)
        print(f'{name:24s} | rows: {df.count()}')
        dfs[name] = df
    return dfs


def save(dfs):
    '''Simpan setiap Spark DataFrame ke format parquet di folder staging.'''
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    for name, df in dfs.items():
        output_path = str(STAGING_DIR / name)
        to_snake_case(df).write.mode('overwrite').parquet(output_path)
        print('disimpan:', output_path)


if __name__ == '__main__':
    spark = SparkSession.builder.appName('owid-environment-extract').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        dfs = extract(spark)
        save(dfs)
    finally:
        spark.stop()