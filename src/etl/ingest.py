"""
Data ingestion module.
"""
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
from loguru import logger

from ..utils.io import load_config, load_csv, load_excel, ensure_dir, save_csv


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
        
    def ingest_csv(self, file_path: str, entity_type: str) -> pd.DataFrame:
        """
        Ingest data from CSV file to Bronze layer.
        
        Args:
            file_path: Path to CSV file
            entity_type: Type of data (athletes, events, performances)
            
        Returns:
            DataFrame with ingested data
        """
        logger.info(f"Ingesting CSV to Bronze: {file_path} as {entity_type}")
        
        try:
            df = load_csv(file_path)
            
            # Add metadata
            df['_source_file'] = os.path.basename(file_path)
            df['_ingest_timestamp'] = datetime.now().isoformat()
            df['_layer'] = 'bronze'
            
            # Save to Bronze layer
            bronze_file = os.path.join(
                self.bronze_path, 
                f"{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            )
            save_csv(df, bronze_file)
            
            logger.info(f"Ingested {len(df)} records to Bronze layer")
            return df
            
        except Exception as e:
            logger.error(f"Error ingesting CSV: {e}")
            raise
    
    def ingest_excel(self, file_path: str, entity_type: str, 
                    sheet_name: str = 0) -> pd.DataFrame:
        """
        Ingest data from Excel file to Bronze layer.
        
        Args:
            file_path: Path to Excel file
            entity_type: Type of data
            sheet_name: Sheet name or index
            
        Returns:
            DataFrame with ingested data
        """
        logger.info(f"Ingesting Excel to Bronze: {file_path} sheet '{sheet_name}' as {entity_type}")
        
        try:
            df = load_excel(file_path, sheet_name=sheet_name)
            
            # Add metadata
            df['_source_file'] = os.path.basename(file_path)
            df['_sheet_name'] = str(sheet_name)
            df['_ingest_timestamp'] = datetime.now().isoformat()
            df['_layer'] = 'bronze'
            
            # Save to Bronze layer
            bronze_file = os.path.join(
                self.bronze_path,
                f"{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
            )
            save_csv(df, bronze_file)
            
            logger.info(f"Ingested {len(df)} records to Bronze layer")
            return df
            
        except Exception as e:
            logger.error(f"Error ingesting Excel: {e}")
            raise
    
    def ingest_directory(self, directory: str, entity_type: str, 
                        file_pattern: str = "*.csv") -> pd.DataFrame:
        """
        Ingest all matching files from directory.
        
        Args:
            directory: Directory path
            entity_type: Type of data
            file_pattern: Glob pattern for files
            
        Returns:
            Combined DataFrame
        """
        logger.info(f"Ingesting directory: {directory} pattern '{file_pattern}'")
        
        path = Path(directory)
        files = list(path.glob(file_pattern))
        
        if not files:
            logger.warning(f"No files found matching {file_pattern} in {directory}")
            return pd.DataFrame()
        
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
            combined_df = pd.concat(dfs, ignore_index=True)
            logger.info(f"Combined {len(dfs)} files, {len(combined_df)} total records")
            return combined_df
        else:
            return pd.DataFrame()


def ingest_data(source: str, entity_type: str, **kwargs) -> pd.DataFrame:
    """
    Main function to ingest data to Bronze layer.
    
    Args:
        source: Path to file or directory
        entity_type: Type of data (athletes, events, performances)
        **kwargs: Additional arguments
        
    Returns:
        DataFrame with ingested data in Bronze layer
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


if __name__ == "__main__":
    # Example usage
    logger.add("logs/ingest_{time}.log", rotation="1 day")
    
    # Example: ingest CSV to Bronze
    # df = ingest_data("data/sample/athletes_sample.csv", "athletes")
    # print(df.head())
