"""
Data transformation module - Silver to Gold layer.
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
        """Initialize transformer for Gold layer."""
        self.config = load_config(config_path)
        self.gold_path = self.config['paths']['gold']
        ensure_dir(self.gold_path)
        self.spark = config.get_spark()
        
    def transform_athletes(self, df: DataFrame) -> DataFrame:
        """
        Transform athlete data for Gold layer (business-ready).
        
        Args:
            df: Validated athlete Spark DataFrame from Silver
            
        Returns:
            Transformed Spark DataFrame for Gold layer
        """
        logger.info(f"Transforming {df.count()} athlete records for Gold layer")
        
        # Standardize names using initcap (title case)
        if 'name' in df.columns:
            df = df.withColumn('name', sf.initcap(sf.trim(sf.col('name'))))
        if 'lastname' in df.columns:
            df = df.withColumn('lastname', sf.initcap(sf.trim(sf.col('lastname'))))

        # Create full name
        if 'name' in df.columns and 'lastname' in df.columns:
            df = df.withColumn('full_name', sf.concat(sf.col('name'), sf.lit(' '), sf.col('lastname')))

        # Standardize gender
        if 'gender_short' in df.columns:
            df = df.withColumn('gender_short', sf.upper(sf.col('gender_short')))

        # Standardize profile
        if 'profile' in df.columns:
            df = df.withColumn('profile', sf.initcap(sf.col('profile')))

        # Add Gold layer metadata
        df = df.withColumn('_layer', sf.lit('gold')) \
               .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))
        
        logger.info("Athlete transformation to Gold complete")
        return df


def transform_data(df: DataFrame, entity_type: str) -> DataFrame:
    """
    Main transformation function - promotes data from Silver to Gold layer.
    
    Args:
        df: Spark DataFrame to transform from Silver
        entity_type: Type of entity
        
    Returns:
        Transformed Spark DataFrame for Gold layer
    """
    transformer = DataTransformer()
    
    if entity_type == 'athletes':
        df_gold = transformer.transform_athletes(df)
    elif entity_type == 'performances':
        # Simplified - add full transform later if needed
        df_gold = df.withColumn('_layer', sf.lit('gold')) \
                    .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))
    elif entity_type == 'events':
        # Simplified - add full transform later if needed
        df_gold = df.withColumn('_layer', sf.lit('gold')) \
                    .withColumn('_transformed_at', sf.lit(datetime.now().isoformat()))
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")
    
    # Save to Gold layer
    gold_file = f"{transformer.gold_path}/{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    df_gold.coalesce(1).write.mode('overwrite').option('header', 'true').csv(gold_file)
    logger.info(f"Gold layer data saved to {gold_file}")
    
    return df_gold


if __name__ == "__main__":
    logger.add("logs/transform_{time}.log", rotation="1 day")
    
    # Example usage
    # df = pd.read_csv("data/silver/athletes.csv")
    # transformed = transform_data(df, 'athletes')
    # print(transformed.head())
