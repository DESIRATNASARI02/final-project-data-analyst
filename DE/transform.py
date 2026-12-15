'''
Transform: standardisasi kode ISO-3, mapping kolom driver kehilangan tutupan pohon,
filter rentang tahun 2019-2024, pembentukan 3 tabel Star Schema (dim_country,
dim_year, fact_forest_country_year), validasi Great Expectations (fail-fast gate),
dan penyimpanan hasil bersih ke format parquet.
'''
from functools import reduce
import os
from pathlib import Path
import great_expectations as gx
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INPUT_DIR = Path('/workspace/data/finalproject/staging')
OUTPUT_DIR = Path('/workspace/data/finalproject/clean')

START_YEAR = 2019
END_YEAR = 2024
TARGET_YEARS = list(range(START_YEAR, END_YEAR + 1))

SINGLE_METRIC_DATASETS = {
    'carbon_tax': 'carbon_tax_status',
    'forest_share': 'forest_area_pct',
    'land_area': 'land_area_ha',
    'protected_area': 'protected_area_pct',
    'oda_biodiversity': 'biodiversity_oda_usd',
    'tree_cover_loss': 'tree_cover_loss_ha',
    'net_zero': 'net_zero_status',
}

ALL_DATASETS = list(SINGLE_METRIC_DATASETS.keys()) + ['tree_cover_loss_driven']

DRIVER_TARGET_COLS = [
    'loss_permanent_agriculture_ha',
    'loss_mining_energy_ha',
    'loss_settlements_ha',
    'loss_shifting_cultivation_ha',
    'loss_logging_ha',
    'loss_wildfire_ha',
    'loss_other_natural_ha',
]


def read_raw(spark):
    '''Baca seluruh dataset parquet hasil tahap extract dari folder staging.'''
    return {name: spark.read.parquet(str(INPUT_DIR / name)) for name in ALL_DATASETS}


def transform_iso3(df, new_value_col):
    '''Deteksi kolom metrik dinamis, rename kolom, map Kosovo, dan filter ketat ISO-3.'''
    base_cols = {'entity', 'code', 'year'}
    metric_cols = [col for col in df.columns if col not in base_cols]

    if len(metric_cols) != 1:
        raise ValueError(f'Expected 1 metric column, found {metric_cols}')

    value_col = metric_cols[0]

    return (
        df.withColumnRenamed('entity', 'country_name')
        .withColumnRenamed('code', 'country_code')
        .withColumnRenamed(value_col, new_value_col)
        .withColumn(
            'country_code',
            F.when(F.col('country_code') == 'OWID_KOS', F.lit('XKX'))
            .otherwise(F.col('country_code')),
        )
        .filter(F.col('country_code').isNotNull() & (F.length(F.col('country_code')) == 3))
        .withColumn('year', F.col('year').cast('int'))
        .select('country_code', 'country_name', 'year', new_value_col)
    )


def map_driver_column(col_name):
    '''Petakan nama kolom driver kehilangan tutupan pohon ke nama kolom standar.'''
    c = col_name.lower()
    if 'other' in c or 'natural' in c:
        return 'loss_other_natural_ha'
    if 'agriculture' in c or 'commodity' in c:
        return 'loss_permanent_agriculture_ha'
    if 'mining' in c or 'energy' in c or 'hard_commodit' in c:
        return 'loss_mining_energy_ha'
    if 'settlement' in c or 'infrastructure' in c:
        return 'loss_settlements_ha'
    if 'shifting' in c:
        return 'loss_shifting_cultivation_ha'
    if 'logging' in c or 'forestry' in c:
        return 'loss_logging_ha'
    if 'wildfire' in c or 'fire' in c:
        return 'loss_wildfire_ha'
    return None


def transform_tree_loss_driver_wide(df):
    '''Transformasi dataset tree_cover_loss_driven menjadi 7 kolom driver standar.'''
    base_cols = {'entity', 'code', 'year'}
    rename_map = {
        'entity': 'country_name',
        'code': 'country_code',
    }
    used_targets = set()

    for col in df.columns:
        if col not in base_cols:
            mapped = map_driver_column(col)
            if mapped and mapped not in used_targets:
                rename_map[col] = mapped
                used_targets.add(mapped)

    cleaned = df
    for old_col, new_col in rename_map.items():
        cleaned = cleaned.withColumnRenamed(old_col, new_col)

    cleaned = (
        cleaned.withColumn(
            'country_code',
            F.when(F.col('country_code') == 'OWID_KOS', F.lit('XKX'))
            .otherwise(F.col('country_code')),
        )
        .filter(F.col('country_code').isNotNull() & (F.length(F.col('country_code')) == 3))
        .withColumn('year', F.col('year').cast('int'))
    )

    for col in DRIVER_TARGET_COLS:
        if col not in cleaned.columns:
            cleaned = cleaned.withColumn(col, F.lit(None).cast('double'))

    return cleaned.select('country_code', 'country_name', 'year', *DRIVER_TARGET_COLS)


def build_dim_country(country_dfs, df_netzero):
    '''Bangun dimensi negara beserta status target net-zero.'''
    all_countries = (
        reduce(
            lambda a, b: a.unionByName(b),
            [df.select('country_code', 'country_name') for df in country_dfs],
        )
        .dropDuplicates(['country_code'])
        .orderBy('country_code')
    )

    df_netzero_dim = (
        df_netzero.select('country_code', 'net_zero_status')
        .dropDuplicates(['country_code'])
    )

    return all_countries.join(df_netzero_dim, on='country_code', how='left').orderBy('country_code')


def build_dim_year(spark):
    '''Bangun dimensi tahun untuk rentang 2019-2024.'''
    return (
        spark.createDataFrame([(int(y),) for y in TARGET_YEARS], ['year'])
        .withColumn('year', F.col('year').cast('int'))
        .orderBy('year')
    )


def build_fact_forest_country_year(dim_country, dim_year, annual_dfs):
    '''Bangun tabel fakta tahunan dari master spine dan left join seluruh metrik.'''
    spine = dim_country.select('country_code').distinct().crossJoin(dim_year)

    fact = (
        spine
        .join(annual_dfs['land_area'].select('country_code', 'year', 'land_area_ha'), on=['country_code', 'year'], how='left')
        .join(annual_dfs['forest_share'].select('country_code', 'year', 'forest_area_pct'), on=['country_code', 'year'], how='left')
        .join(annual_dfs['tree_cover_loss'].select('country_code', 'year', 'tree_cover_loss_ha'), on=['country_code', 'year'], how='left')
        .join(annual_dfs['tree_cover_loss_driven'].select('country_code', 'year', *DRIVER_TARGET_COLS), on=['country_code', 'year'], how='left')
        .join(annual_dfs['protected_area'].select('country_code', 'year', 'protected_area_pct'), on=['country_code', 'year'], how='left')
        .join(annual_dfs['carbon_tax'].select('country_code', 'year', 'carbon_tax_status'), on=['country_code', 'year'], how='left')
        .join(annual_dfs['oda_biodiversity'].select('country_code', 'year', 'biodiversity_oda_usd'), on=['country_code', 'year'], how='left')
    )

    metric_cols = [
        'land_area_ha',
        'forest_area_pct',
        'tree_cover_loss_ha',
        'protected_area_pct',
        'carbon_tax_status',
        'biodiversity_oda_usd',
    ] + DRIVER_TARGET_COLS

    return (
        fact.dropna(how='all', subset=metric_cols)
        .withColumn('carbon_tax_status', F.coalesce(F.col('carbon_tax_status'), F.lit('no_carbon_tax')))
        .orderBy('country_code', 'year')
    )


def clean(spark, raw_dfs):
    '''Jalankan seluruh pipeline transformasi menjadi 3 tabel Star Schema.'''
    iso_dfs = {
        name: transform_iso3(raw_dfs[name], metric_col)
        for name, metric_col in SINGLE_METRIC_DATASETS.items()
    }
    iso_dfs['tree_cover_loss_driven'] = transform_tree_loss_driver_wide(raw_dfs['tree_cover_loss_driven'])

    annual_keys = [
        'carbon_tax',
        'forest_share',
        'land_area',
        'protected_area',
        'oda_biodiversity',
        'tree_cover_loss',
        'tree_cover_loss_driven',
    ]
    annual_dfs = {
        k: iso_dfs[k].filter(F.col('year').isin(TARGET_YEARS))
        for k in annual_keys
    }

    annual_dfs['carbon_tax'] = annual_dfs['carbon_tax'].withColumn(
        'carbon_tax_status',
        F.when(F.col('carbon_tax_status') == 'No carbon tax', F.lit('no_carbon_tax'))
        .when(F.col('carbon_tax_status') == 'Has a carbon tax', F.lit('national'))
        .when(
            F.col('carbon_tax_status') == 'Has a carbon tax only at a sub-national level',
            F.lit('sub_national'),
        ),
    )

    df_netzero = iso_dfs['net_zero']
    country_sources = [
        annual_dfs['land_area'],
        annual_dfs['forest_share'],
        annual_dfs['protected_area'],
        annual_dfs['tree_cover_loss'],
        annual_dfs['carbon_tax'],
        annual_dfs['oda_biodiversity'],
        annual_dfs['tree_cover_loss_driven'],
        df_netzero,
    ]

    dim_country = build_dim_country(country_sources, df_netzero)
    dim_year = build_dim_year(spark)
    fact_forest_country_year = build_fact_forest_country_year(dim_country, dim_year, annual_dfs)

    tables = {
        'dim_country': dim_country,
        'dim_year': dim_year,
        'fact_forest_country_year': fact_forest_country_year,
    }
    for name, df in tables.items():
        print(f'{name}: {df.count()} baris | {len(df.columns)} kolom')

    return tables


def validate_gx(tables):
    '''Validasi kualitas data menggunakan Great Expectations (ephemeral context).'''
    dim_country_pd = tables['dim_country'].toPandas()
    dim_year_pd = tables['dim_year'].toPandas()
    fact_pd = tables['fact_forest_country_year'].toPandas()

    context = gx.get_context(mode='ephemeral')
    data_source = context.data_sources.add_pandas('env_etl_source')

    # --- 1. VALIDASI DIM_COUNTRY ---
    dim_country_asset = data_source.add_dataframe_asset(name='dim_country_asset')
    dim_country_batch = dim_country_asset.add_batch_definition_whole_dataframe('dim_country_batch')
    val_country = dim_country_batch.get_batch(batch_parameters={'dataframe': dim_country_pd})

    suite_country = gx.ExpectationSuite(name='suite_dim_country')
    suite_country.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column='country_code'))
    suite_country.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column='country_code'))
    suite_country.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column='country_name'))
    suite_country.add_expectation(gx.expectations.ExpectColumnValuesToMatchRegex(column='country_code', regex=r'^[A-Z]{3}$'))

    res_country = val_country.validate(suite_country)

    # --- 2. VALIDASI DIM_YEAR ---
    dim_year_asset = data_source.add_dataframe_asset(name='dim_year_asset')
    dim_year_batch = dim_year_asset.add_batch_definition_whole_dataframe('dim_year_batch')
    val_year = dim_year_batch.get_batch(batch_parameters={'dataframe': dim_year_pd})

    suite_year = gx.ExpectationSuite(name='suite_dim_year')
    suite_year.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column='year'))
    suite_year.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column='year'))
    suite_year.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(column='year', min_value=START_YEAR, max_value=END_YEAR)
    )

    res_year = val_year.validate(suite_year)

    # --- 3. VALIDASI FACT_FOREST_COUNTRY_YEAR ---
    fact_asset = data_source.add_dataframe_asset(name='fact_forest_asset')
    fact_batch = fact_asset.add_batch_definition_whole_dataframe('fact_forest_batch')
    val_fact = fact_batch.get_batch(batch_parameters={'dataframe': fact_pd})

    suite_fact = gx.ExpectationSuite(name='suite_fact_forest')
    suite_fact.add_expectation(
        gx.expectations.ExpectCompoundColumnsToBeUnique(column_list=['country_code', 'year'])
    )
    suite_fact.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(column='year', min_value=START_YEAR, max_value=END_YEAR)
    )
    suite_fact.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(column='forest_area_pct', min_value=0, max_value=100)
    )
    suite_fact.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(column='protected_area_pct', min_value=0, max_value=100)
    )
    suite_fact.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column='carbon_tax_status',
            value_set=['no_carbon_tax', 'national', 'sub_national'],
        )
    )

    non_neg_cols = [
        'land_area_ha',
        'tree_cover_loss_ha',
        'biodiversity_oda_usd',
    ] + DRIVER_TARGET_COLS

    for col in non_neg_cols:
        suite_fact.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(column=col, min_value=0)
        )

    res_fact = val_fact.validate(suite_fact)

    if not (res_country.success and res_year.success and res_fact.success):
        raise ValueError(
            f'Great Expectations validation failed! '
            f'(dim_country={res_country.success}, dim_year={res_year.success}, '
            f'fact_forest_country_year={res_fact.success})'
        )

    print('Semua validasi Great Expectations PASSED!')


def save(tables):
    '''Simpan ketiga tabel hasil transformasi ke folder clean dalam format parquet.'''
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        output_path = str(OUTPUT_DIR / name)
        df.write.mode('overwrite').parquet(output_path)
        print('disimpan:', output_path, '| baris:', df.count())


if __name__ == '__main__':
    spark = SparkSession.builder.appName('owid-environment-transform').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        raw_dfs = read_raw(spark)
        tables = clean(spark, raw_dfs)
        validate_gx(tables)
        save(tables)
    finally:
        spark.stop()