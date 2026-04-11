"""
Data transformation module - Silver to Gold layer.

ADR (Firebase) entities are handled by the generic query engine in
``src/orchestration/query.py`` — no entity-specific code lives here.
"""
from datetime import datetime
from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from loguru import logger
from ..utils.io import load_config, ensure_dir
from ..utils.config import config


class DataTransformer:
    """Transforms and enriches data for Gold layer (business-ready)."""

    def __init__(self, config_path: str = "configs/config.yaml"):
        self.config = load_config(config_path)
        self.gold_path = self.config['paths']['gold']
        ensure_dir(self.gold_path)
        self.spark = config.get_spark()

    def transform_athletes(self, df: DataFrame) -> DataFrame:
        logger.info(f"Transforming {df.count()} athlete records for Gold layer")

        if 'name' in df.columns:
            df = df.withColumn('name', sf.initcap(sf.trim(sf.col('name'))))
        if 'lastname' in df.columns:
            df = df.withColumn('lastname', sf.initcap(sf.trim(sf.col('lastname'))))
        if 'name' in df.columns and 'lastname' in df.columns:
            df = df.withColumn('full_name', sf.concat(sf.col('name'), sf.lit(' '), sf.col('lastname')))
        if 'gender_short' in df.columns:
            df = df.withColumn('gender_short', sf.upper(sf.col('gender_short')))
        if 'profile' in df.columns:
            df = df.withColumn('profile', sf.initcap(sf.col('profile')))

        df = df.withColumn('_layer', sf.lit('gold')) \
               .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))

        logger.info("Athlete transformation to Gold complete")
        return df


def transform_data(df: DataFrame, entity_type: str) -> DataFrame:
    """
    Main transformation function — promotes data from Silver to Gold layer.

    Supported entity types: athletes, events, performances.
    ADR Firebase entities (adr_entrenamientos, adr_progresos, adr_perfiles)
    are handled directly by the query engine in adr_etl.py.
    """
    transformer = DataTransformer()

    if entity_type == 'athletes':
        df_gold = transformer.transform_athletes(df)
    elif entity_type in ('performances', 'events'):
        df_gold = df.withColumn('_layer', sf.lit('gold')) \
                    .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")

    gold_file = (
        f"{transformer.gold_path}/{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    )
    df_gold.toPandas().to_csv(gold_file, index=False)
    logger.info(f"Gold layer data saved to {gold_file}")

    return df_gold
