"""
Data export module - Export from Gold layer.
"""
import os
from typing import Dict, List
from pyspark.sql import DataFrame
from loguru import logger
from ..utils.io import load_config, ensure_dir
from ..utils.config import config


class DataExporter:
    """Exports processed data from Gold layer to various formats."""
    
    def __init__(self, config_path: str = "configs/config.yaml"):
        """Initialize exporter for Gold layer outputs."""
        self.config = load_config(config_path)
        self.gold_path = self.config['paths']['gold']
        self.export_config = self.config.get('export', {})
        ensure_dir(self.gold_path)
        self.spark = config.get_spark()
        
    def export_to_csv(self, df: DataFrame, filename: str) -> str:
        """
        Export Spark DataFrame to CSV in Gold layer.
        
        Args:
            df: Spark DataFrame to export
            filename: Output filename
            
        Returns:
            Path to exported file
        """
        filepath = os.path.join(self.gold_path, filename)
        df.coalesce(1).write.mode('overwrite').option('header', 'true').csv(filepath)
        logger.info(f"Exported {df.count()} records to CSV (Gold): {filepath}")
        return filepath
    
    def export_to_json(self, df: DataFrame, filename: str) -> str:
        """
        Export Spark DataFrame to JSON in Gold layer.
        
        Args:
            df: Spark DataFrame to export
            filename: Output filename
        
        Returns:
            Path to exported file
        """
        filepath = os.path.join(self.gold_path, filename)
        df.coalesce(1).write.mode('overwrite').json(filepath)
        logger.info(f"Exported {df.count()} records to JSON (Gold): {filepath}")
        return filepath


def export_data(df: DataFrame, filename: str, formats: List[str] = None) -> Dict[str, str]:
    """
    Main export function - export from Gold layer.
    
    Args:
        df: Spark DataFrame to export from Gold
        filename: Base filename
        formats: List of formats ('csv', 'json')
        
    Returns:
        Dictionary mapping format to filepath
    """
    exporter = DataExporter()
    
    if formats is None:
        formats = exporter.export_config.get('formats', ['csv'])
    
    exported = {}
    
    for fmt in formats:
        if fmt == 'csv':
            exported['csv'] = exporter.export_to_csv(df, filename)
        elif fmt == 'json':
            exported['json'] = exporter.export_to_json(df, filename)
        else:
            logger.warning(f"Unknown format: {fmt}")
    
    return exported


if __name__ == "__main__":
    logger.add("logs/export_{time}.log", rotation="1 day")
    
    # Example usage
    # df = pd.read_csv("data/gold/athletes.csv")
    # exported = export_data(df, 'athletes_final', formats=['csv', 'excel'])
    # print(exported)
