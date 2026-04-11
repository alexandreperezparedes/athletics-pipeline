"""
Data validation module - Bronze to Silver layer.

ADR (Firebase) entities are handled by the generic query engine in
``src/orchestration/query.py`` — no entity-specific code lives here.
"""
from datetime import datetime
from typing import Dict, Tuple

from pyspark.sql import DataFrame
import pyspark.sql.functions as sf
from loguru import logger

from ..utils.io import load_config, ensure_dir
from ..utils.config import config


class DataValidator:
    """Validates data and promotes from Bronze to Silver layer."""

    def __init__(self, config_path: str = "configs/config.yaml"):
        self.config = load_config(config_path)
        self.validation_rules = self.config.get('validation', {})
        self.silver_path = self.config['paths']['silver']
        ensure_dir(self.silver_path)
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


def validate_data(df: DataFrame, entity_type: str) -> Tuple[DataFrame, Dict]:
    """
    Main validation function — promotes data from Bronze to Silver layer.

    Supported entity types: athletes, events, performances.
    ADR Firebase entities (adr_entrenamientos, adr_progresos, adr_perfiles)
    are handled directly by the query engine in adr_etl.py.
    """
    validator = DataValidator()

    if entity_type == 'athletes':
        df_clean, report = validator.validate_athletes(df)
    elif entity_type in ('performances', 'events'):
        df_clean = df.withColumn('_layer', sf.lit('silver')) \
                     .withColumn('_validated_at', sf.lit(datetime.now().isoformat()))
        report = {'total_records': df.count(), 'valid_records': df_clean.count(), 'issues': []}
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")

    silver_file = (
        f"{validator.silver_path}/{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    )
    df_clean.toPandas().to_csv(silver_file, index=False)
    logger.info(f"Silver layer data saved to {silver_file}")

    return df_clean, report
