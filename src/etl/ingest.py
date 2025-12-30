"""
Data ingestion module.
"""
import os
from datetime import datetime
from pathlib import Path
from pyspark.sql import DataFrame
from pyspark.sql.functions import lit
from loguru import logger
from ..utils.io import load_config, ensure_dir
from ..connectors import get_connector
from ..utils.config import config


class DataIngestor:
    """Handles data ingestion to Bronze layer (raw data)."""
    
    def __init__(self, config_path: str = "configs/config.yaml"):
        """
        Initialize data ingestor for Bronze layer.
        
        Args:
            config_path: Path to configuration file
        """
        self.config = load_config(config_path)
        self.bronze_path = self.config['paths']['bronze']
        ensure_dir(self.bronze_path)
        self.spark = config.get_spark()
        
    def ingest_csv(self, file_path: str, entity_type: str) -> DataFrame:
        """
        Ingest data from CSV file to Bronze layer.
        
        Args:
            file_path: Path to CSV file
            entity_type: Type of data (athletes, events, performances)
            
        Returns:
            Spark DataFrame with ingested data
        """
        # Delegate to connector-based ingestion for consistency.
        return self.ingest_with_connector(file_path, entity_type, connector_name="csv")
    
    def ingest_excel(self, file_path: str, entity_type: str, 
                    sheet_name: str = 0) -> DataFrame:
        """
        Ingest data from Excel file to Bronze layer.
        
        Args:
            file_path: Path to Excel file
            entity_type: Type of data
            sheet_name: Sheet name or index
            
        Returns:
            Spark DataFrame with ingested data
        """
        # Delegate to connector-based ingestion for consistency.
        return self.ingest_with_connector(file_path, entity_type, connector_name="excel", sheet_name=sheet_name)
    
    def ingest_directory(self, directory: str, entity_type: str, 
                        file_pattern: str = "*.csv") -> DataFrame:
        """
        Ingest all matching files from directory.
        
        Args:
            directory: Directory path
            entity_type: Type of data
            file_pattern: Glob pattern for files
            
        Returns:
            Combined Spark DataFrame
        """
        logger.info(f"Ingesting directory: {directory} pattern '{file_pattern}'")
        
        path = Path(directory)
        files = list(path.glob(file_pattern))
        
        if not files:
            logger.warning(f"No files found matching {file_pattern} in {directory}")
            return self.spark.createDataFrame([], schema=None)
        
        dfs = []
        for file in files:
            try:
                if file.suffix.lower() == '.csv':
                    df = self.ingest_csv(str(file), entity_type)
                elif file.suffix.lower() in ['.xlsx', '.xls']:
                    df = self.ingest_excel(str(file), entity_type)
                else:
                    logger.warning(f"Unsupported file type: {file}")
                    continue
                dfs.append(df)
            except Exception as e:
                logger.error(f"Error processing {file}: {e}")
                continue
        
        if dfs:
            from functools import reduce
            combined_df = reduce(lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True), dfs)
            logger.info(f"Combined {len(dfs)} files, {combined_df.count()} total records")
            return combined_df
        else:
            return self.spark.createDataFrame([], schema=None)

    def ingest_with_connector(self, source: str, entity_type: str, connector_name: str = "csv",
                              write_to_bronze: bool = True, **kwargs) -> DataFrame:
        """
        Ingest using a named connector (CSV, API, DB, ...).

        This returns the Spark DataFrame produced by the connector. By default it will
        also persist the result to the Bronze path (keeps backward compatibility).

        Args:
            source: source path or identifier understood by the connector
            entity_type: entity name used to build bronze filename
            connector_name: connector key (default: 'csv')
            write_to_bronze: if True, save DataFrame to Bronze path
            **kwargs: passed to connector.read()

        Returns:
            Spark DataFrame loaded by the connector
        """
        logger.info(f"Ingesting via connector '{connector_name}': {source}")
        connector = get_connector(connector_name)
        df = connector.run(source, **kwargs)

        # Add medallion metadata if not present
        if '_layer' not in df.columns:
            df = df.withColumn('_layer', lit('bronze'))
        if '_ingest_timestamp' not in df.columns:
            df = df.withColumn('_ingest_timestamp', lit(datetime.now().isoformat()))

        if write_to_bronze:
            bronze_file = os.path.join(
                self.bronze_path,
                f"{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            )
            df.coalesce(1).write.mode('overwrite').option('header', 'true').csv(bronze_file)
            logger.info(f"Persisted ingestion to Bronze: {bronze_file}")

        return df


def ingest_data(source: str, entity_type: str, **kwargs) -> DataFrame:
    """
    Main function to ingest data to Bronze layer.
    
    Args:
        source: Path to file or directory
        entity_type: Type of data (athletes, events, performances)
        **kwargs: Additional arguments
        
    Returns:
        Spark DataFrame with ingested data in Bronze layer
    """
    ingestor = DataIngestor()
    
    if os.path.isdir(source):
        return ingestor.ingest_directory(source, entity_type, **kwargs)
    elif source.endswith('.csv'):
        return ingestor.ingest_csv(source, entity_type)
    elif source.endswith(('.xlsx', '.xls')):
        sheet_name = kwargs.get('sheet_name', 0)
        return ingestor.ingest_excel(source, entity_type, sheet_name)
    else:
        raise ValueError(f"Unsupported source: {source}")


def ingest_via_connector(source: str, entity_type: str, connector: str = "csv", write: bool = True, **kwargs) -> DataFrame:
    """Utility function to ingest using a connector (module-level helper).

    Example:
        from src.etl.ingest import ingest_via_connector
        df = ingest_via_connector('data/sample/athletes_sample.csv', 'athletes', connector='csv')
    """
    ingestor = DataIngestor()
    return ingestor.ingest_with_connector(source, entity_type, connector_name=connector, write_to_bronze=write, **kwargs)


if __name__ == "__main__":
    # Example usage
    logger.add("logs/ingest_{time}.log", rotation="1 day")
    
    # Example: ingest CSV to Bronze
    # df = ingest_data("data/sample/athletes_sample.csv", "athletes")
    # print(df.head())
