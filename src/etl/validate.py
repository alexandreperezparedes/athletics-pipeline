"""
Data validation module - Bronze to Silver layer.
"""
from typing import Dict, Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import lit
from loguru import logger

from ..utils.io import load_config, ensure_dir
from ..utils.config import config


class DataValidator:
    """Validates data and promotes from Bronze to Silver layer."""
    
    def __init__(self, config_path: str = "configs/config.yaml"):
        """Initialize validator for Silver layer."""
        self.config = load_config(config_path)
        self.validation_rules = self.config.get('validation', {})
        self.silver_path = self.config['paths']['silver']
        ensure_dir(self.silver_path)
        self.spark = config.get_spark()
        
    def validate_athletes(self, df: DataFrame) -> Tuple[DataFrame, Dict]:
        """
        Validate athlete data and save to Silver layer.
        
        Args:
            df: Spark DataFrame with athlete data from Bronze
            
        Returns:
            Tuple of (clean_df, validation_report)
        """
        logger.info(f"Validating {df.count()} athlete records for Silver layer")
        
        required_columns = ['id', 'name', 'lastname', 'gender_short']
        missing = [col for col in required_columns if col not in df.columns]
        
        if missing:
            raise ValueError(f"Missing required columns: {missing}")
        
        # Data quality checks
        issues = []
        
        # Check for duplicates
        total_count = df.count()
        distinct_count = df.select('id').distinct().count()
        if distinct_count < total_count:
            issues.append(f"Found {total_count - distinct_count} duplicate athlete IDs")
        
        # Remove duplicates, keep first occurrence
        df_clean = df.dropDuplicates(['id'])
        
        # Add Silver layer metadata
        from datetime import datetime
        df_clean = df_clean.withColumn('_layer', lit('silver')) \
                           .withColumn('_validated_at', lit(datetime.now().isoformat()))
        
        report = {
            'layer': 'silver',
            'total_records': total_count,
            'valid_records': df_clean.count(),
            'removed_records': total_count - df_clean.count(),
            'issues': issues
        }
        
        logger.info(f"Validation complete: {report['valid_records']} records promoted to Silver")
        return df_clean, report


def validate_data(df: DataFrame, entity_type: str) -> Tuple[DataFrame, Dict]:
    """
    Main validation function - promotes data from Bronze to Silver layer.
    
    Args:
        df: Spark DataFrame to validate from Bronze
        entity_type: Type of entity (athletes, events, performances)
        
    Returns:
        Tuple of (validated_df for Silver, validation_report)
    """
    validator = DataValidator()
    
    if entity_type == 'athletes':
        df_clean, report = validator.validate_athletes(df)
    elif entity_type == 'performances':
        # Simplified for now - can expand later
        df_clean, report = df, {'total_records': df.count(), 'valid_records': df.count(), 'issues': []}
    elif entity_type == 'events':
        # Simplified for now - can expand later
        df_clean, report = df, {'total_records': df.count(), 'valid_records': df.count(), 'issues': []}
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")
    
    # Save to Silver layer
    from datetime import datetime
    silver_file = f"{validator.silver_path}/{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    df_clean.coalesce(1).write.mode('overwrite').option('header', 'true').csv(silver_file)
    logger.info(f"Silver layer data saved to {silver_file}")
    
    return df_clean, report


if __name__ == "__main__":
    logger.add("logs/validate_{time}.log", rotation="1 day")
    
    # Example usage
    # df = pd.read_csv("data/bronze/athletes.csv")
    # clean_df, report = validate_data(df, 'athletes')
    # print(report)
