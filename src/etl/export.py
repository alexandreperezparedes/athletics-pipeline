"""
Data export module - Export from Gold layer.
"""
import os
from datetime import datetime
from typing import Dict, List

import pandas as pd
from loguru import logger

from ..utils.io import load_config, save_csv, save_excel, save_json, ensure_dir


class DataExporter:
    """Exports processed data from Gold layer to various formats."""
    
    def __init__(self, config_path: str = "configs/config.yaml"):
        """Initialize exporter for Gold layer outputs."""
        self.config = load_config(config_path)
        self.gold_path = self.config['paths']['gold']
        self.export_config = self.config.get('export', {})
        ensure_dir(self.gold_path)
        
    def export_to_csv(self, df: pd.DataFrame, filename: str) -> str:
        """
        Export DataFrame to CSV in Gold layer.
        
        Args:
            df: DataFrame to export
            filename: Output filename
            
        Returns:
            Path to exported file
        """
        filepath = os.path.join(self.gold_path, f"{filename}.csv")
        save_csv(df, filepath)
        logger.info(f"Exported {len(df)} records to CSV (Gold): {filepath}")
        return filepath
    
    def export_to_excel(self, df: pd.DataFrame, filename: str, 
                       sheet_name: str = "Data") -> str:
        """
        Export DataFrame to Excel in Gold layer.
        
        Args:
            df: DataFrame to export
            filename: Output filename
            sheet_name: Sheet name
            
        Returns:
            Path to exported file
        """
        filepath = os.path.join(self.gold_path, f"{filename}.xlsx")
        save_excel(df, filepath, sheet_name=sheet_name)
        logger.info(f"Exported {len(df)} records to Excel (Gold): {filepath}")
        return filepath
    
    def export_to_json(self, df: pd.DataFrame, filename: str, 
                      orient: str = 'records') -> str:
        """
        Export DataFrame to JSON in Gold layer.
        
        Args:
            df: DataFrame to export
            filename: Output filename
            orient: JSON orientation
            
        Returns:
            Path to exported file
        """
        filepath = os.path.join(self.gold_path, f"{filename}.json")
        data = df.to_dict(orient=orient)
        save_json(data, filepath)
        logger.info(f"Exported {len(df)} records to JSON (Gold): {filepath}")
        return filepath
    
    def export_all_formats(self, df: pd.DataFrame, base_filename: str) -> Dict[str, str]:
        """
        Export to all configured formats in Gold layer.
        
        Args:
            df: DataFrame to export
            base_filename: Base filename
            
        Returns:
            Dictionary mapping format to filepath
        """
        logger.info(f"Exporting {len(df)} records to all formats in Gold layer")
        
        formats = self.export_config.get('formats', ['csv'])
        exported = {}
        
        if 'csv' in formats:
            exported['csv'] = self.export_to_csv(df, base_filename)
        
        if 'excel' in formats:
            exported['excel'] = self.export_to_excel(df, base_filename)
        
        if 'json' in formats:
            exported['json'] = self.export_to_json(df, base_filename)
        
        # Export metadata if configured
        if self.export_config.get('include_metadata', True):
            metadata = self._generate_metadata(df, base_filename)
            metadata_path = os.path.join(self.gold_path, f"{base_filename}_metadata.json")
            save_json(metadata, metadata_path)
            exported['metadata'] = metadata_path
        
        return exported
    
    def export_report(self, data: Dict, report_name: str) -> str:
        """
        Export analysis report to Gold layer.
        
        Args:
            data: Report data
            report_name: Report name
            
        Returns:
            Path to report file
        """
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filepath = os.path.join(self.gold_path, f"{report_name}_{timestamp}.json")
        save_json(data, filepath)
        logger.info(f"Exported report to Gold: {filepath}")
        return filepath
    
    @staticmethod
    def _generate_metadata(df: pd.DataFrame, name: str) -> Dict:
        """Generate metadata for exported data from Gold layer."""
        return {
            'name': name,
            'layer': 'gold',
            'export_timestamp': datetime.now().isoformat(),
            'record_count': len(df),
            'columns': list(df.columns),
            'dtypes': {col: str(dtype) for col, dtype in df.dtypes.items()},
            'memory_usage': df.memory_usage(deep=True).sum(),
            'null_counts': df.isnull().sum().to_dict()
        }


def export_data(df: pd.DataFrame, filename: str, formats: List[str] = None) -> Dict[str, str]:
    """
    Main export function - export from Gold layer.
    
    Args:
        df: DataFrame to export from Gold
        filename: Base filename
        formats: List of formats ('csv', 'excel', 'json')
        
    Returns:
        Dictionary mapping format to filepath
    """
    exporter = DataExporter()
    
    if formats is None:
        return exporter.export_all_formats(df, filename)
    
    exported = {}
    
    for fmt in formats:
        if fmt == 'csv':
            exported['csv'] = exporter.export_to_csv(df, filename)
        elif fmt == 'excel':
            exported['excel'] = exporter.export_to_excel(df, filename)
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
