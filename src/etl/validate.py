"""
Data validation module - Bronze to Silver layer.

ADR (Firebase) entities are processed by the ADR ETL pipeline in
``src/orchestration/flows/adr/etl.py`` using generic steps from
``src/etl/steps.py`` — no entity-specific code lives here.
"""
from datetime import datetime
from typing import Dict, Tuple

from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from loguru import logger

from ..utils.config import config


class DataValidator:
    """Validates data and promotes from Bronze to Silver layer."""

    def __init__(self, config_path: str = "configs/config.yaml"):
        self.spark = config.get_spark()

    def validate_athletes(self, df: DataFrame) -> Tuple[DataFrame, Dict]:
        logger.info(f"Validating {df.count()} athlete records for Silver layer")

        required_columns = ['id', 'name', 'lastname', 'gender_short']
        missing = [col for col in required_columns if col not in df.columns]
        if missing:
            raise ValueError(f"Missing required columns: {missing}")

        issues = []
        total_count = df.count()
        distinct_count = df.select('id').distinct().count()
        if distinct_count < total_count:
            issues.append(f"Found {total_count - distinct_count} duplicate athlete IDs")

        df_clean = df.dropDuplicates(['id']) \
                     .withColumn('_layer', sf.lit('silver')) \
                     .withColumn('_validated_at', sf.lit(datetime.now().isoformat()))

        report = {
            'layer': 'silver',
            'total_records': total_count,
            'valid_records': df_clean.count(),
            'removed_records': total_count - df_clean.count(),
            'issues': issues,
        }
        logger.info(f"Validation complete: {report['valid_records']} records promoted to Silver")
        return df_clean, report

    def run(self, df: DataFrame, entity: str) -> DataFrame:
        """Implements the Step protocol. Validates and promotes df to Silver."""
        if entity == 'athletes':
            df_clean, report = self.validate_athletes(df)
            logger.info(f"Validation report: {report}")
            return df_clean
        elif entity in ('performances', 'events'):
            return df.withColumn('_layer', sf.lit('silver')) \
                     .withColumn('_validated_at', sf.lit(datetime.now().isoformat()))
        else:
            raise ValueError(f"Unknown entity type: {entity}")


def validate_data(df: DataFrame, entity_type: str) -> DataFrame:
    """
    Promotes data from Bronze to Silver layer. Returns a clean DataFrame.

    Does NOT write to disk — the caller (flow) is responsible for persisting
    the result. Supported entity types: athletes, events, performances.
    """
    return DataValidator().run(df, entity_type)
