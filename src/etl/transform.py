"""
Data transformation module - Silver to Gold layer.

ADR (Firebase) entities are processed by the ADR ETL pipeline in
``src/orchestration/flows/adr/etl.py`` using generic steps from
``src/etl/steps.py`` — no entity-specific code lives here.
"""
from datetime import datetime
from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from loguru import logger
from ..utils.config import config


class DataTransformer:
    """Transforms and enriches data for Gold layer (business-ready)."""

    def __init__(self, config_path: str = "configs/config.yaml"):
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

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        """Implements the Step protocol. Transforms df to Gold layer."""
        if entity == 'athletes':
            return self.transform_athletes(df)
        elif entity in ('performances', 'events'):
            return df.withColumn('_layer', sf.lit('gold')) \
                     .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))
        else:
            raise ValueError(f"Unknown entity type: {entity}")


def transform_data(df: DataFrame, entity_type: str) -> DataFrame:
    """
    Promotes data from Silver to Gold layer. Returns a transformed DataFrame.

    Does NOT write to disk — the caller (flow) is responsible for persisting
    the result. Supported entity types: athletes, events, performances.
    """
    return DataTransformer().run(df, entity_type)
