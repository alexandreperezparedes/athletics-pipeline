"""
Data validation module - Bronze to Silver layer.
"""
from typing import Dict, List, Tuple

import pandas as pd
from loguru import logger

from ..utils.io import load_config, save_csv, save_json, ensure_dir
from ..utils.schema import SchemaValidator, validate_dataframe_schema


class DataValidator:
    """Validates data and promotes from Bronze to Silver layer."""
    
    def __init__(self, config_path: str = "configs/config.yaml"):
        """Initialize validator for Silver layer."""
        self.config = load_config(config_path)
        schema_path = self.config['schema']['path']
        self.validator = SchemaValidator(schema_path)
        self.validation_rules = self.config.get('validation', {})
        self.silver_path = self.config['paths']['silver']
        ensure_dir(self.silver_path)
        
    def validate_athletes(self, df: pd.DataFrame) -> Tuple[pd.DataFrame, Dict]:
        """
        Validate athlete data and save to Silver layer.
        
        Args:
            df: DataFrame with athlete data from Bronze
            
        Returns:
            Tuple of (clean_df, validation_report)
        """
        logger.info(f"Validating {len(df)} athlete records for Silver layer")
        
        required_columns = ['id', 'name', 'surname', 'category']
        is_valid, missing = validate_dataframe_schema(df, required_columns)
        
        if not is_valid:
            raise ValueError(f"Missing required columns: {missing}")
        
        # Data quality checks
        issues = []
        
        # Check for duplicates
        duplicates = df[df.duplicated(subset=['id'], keep=False)]
        if not duplicates.empty:
            issues.append(f"Found {len(duplicates)} duplicate athlete IDs")
        
        # Check for missing values
        if not self.validation_rules.get('allow_null_values', False):
            for col in required_columns:
                null_count = df[col].isnull().sum()
                if null_count > 0:
                    issues.append(f"Column '{col}' has {null_count} null values")
        
        # Remove duplicates, keep first occurrence
        df_clean = df.drop_duplicates(subset=['id'], keep='first')
        
        # Add Silver layer metadata
        df_clean = df_clean.copy()
        df_clean['_layer'] = 'silver'
        df_clean['_validated_at'] = pd.Timestamp.now().isoformat()
        
        report = {
            'layer': 'silver',
            'total_records': len(df),
            'valid_records': len(df_clean),
            'removed_records': len(df) - len(df_clean),
            'issues': issues
        }
        
        logger.info(f"Validation complete: {report['valid_records']} records promoted to Silver")
        return df_clean, report
    
    def validate_performances(self, df: pd.DataFrame) -> Tuple[pd.DataFrame, Dict]:
        """
        Validate performance data.
        
        Args:
            df: DataFrame with performance data
            
        Returns:
            Tuple of (clean_df, validation_report)
        """
        logger.info(f"Validating {len(df)} performance records")
        
        required_columns = ['athlete_id', 'event_id', 'discipline', 'mark']
        is_valid, missing = validate_dataframe_schema(df, required_columns)
        
        if not is_valid:
            raise ValueError(f"Missing required columns: {missing}")
        
        issues = []
        
        # Check for invalid marks (null or empty)
        invalid_marks = df[df['mark'].isnull() | (df['mark'] == '')]
        if not invalid_marks.empty:
            issues.append(f"Found {len(invalid_marks)} records with invalid marks")
            df = df[~(df['mark'].isnull() | (df['mark'] == ''))]
        
        # Validate discipline values
        valid_disciplines = [
            '60m', '100m', '200m', '400m', '800m', '1500m', '3000m', '5000m',
            '60m_vallas', '100m_vallas', '110m_vallas', '400m_vallas',
            'altura', 'longitud', 'triple', 'pertiga', 'peso', 'disco', 'jabalina', 'martillo',
            '4x100m', '4x400m'
        ]
        
        invalid_disciplines = df[~df['discipline'].isin(valid_disciplines)]
        if not invalid_disciplines.empty:
            issues.append(f"Found {len(invalid_disciplines)} records with invalid disciplines")
        
        df_clean = df[df['discipline'].isin(valid_disciplines)]
        
        report = {
            'total_records': len(df),
            'valid_records': len(df_clean),
            'removed_records': len(df) - len(df_clean),
            'issues': issues
        }
        
        logger.info(f"Validation complete: {report['valid_records']} valid records")
        return df_clean, report
    
    def validate_events(self, df: pd.DataFrame) -> Tuple[pd.DataFrame, Dict]:
        """
        Validate event data.
        
        Args:
            df: DataFrame with event data
            
        Returns:
            Tuple of (clean_df, validation_report)
        """
        logger.info(f"Validating {len(df)} event records")
        
        required_columns = ['event_id', 'name', 'date', 'type']
        is_valid, missing = validate_dataframe_schema(df, required_columns)
        
        if not is_valid:
            raise ValueError(f"Missing required columns: {missing}")
        
        issues = []
        
        # Check for duplicates
        duplicates = df[df.duplicated(subset=['event_id'], keep=False)]
        if not duplicates.empty:
            issues.append(f"Found {len(duplicates)} duplicate event IDs")
        
        df_clean = df.drop_duplicates(subset=['event_id'], keep='first')
        
        report = {
            'total_records': len(df),
            'valid_records': len(df_clean),
            'removed_records': len(df) - len(df_clean),
            'issues': issues
        }
        
        logger.info(f"Validation complete: {report['valid_records']} valid records")
        return df_clean, report


def validate_data(df: pd.DataFrame, entity_type: str) -> Tuple[pd.DataFrame, Dict]:
    """
    Main validation function - promotes data from Bronze to Silver layer.
    
    Args:
        df: DataFrame to validate from Bronze
        entity_type: Type of entity (athletes, events, performances)
        
    Returns:
        Tuple of (validated_df for Silver, validation_report)
    """
    validator = DataValidator()
    
    if entity_type == 'athletes':
        df_clean, report = validator.validate_athletes(df)
    elif entity_type == 'performances':
        df_clean, report = validator.validate_performances(df)
    elif entity_type == 'events':
        df_clean, report = validator.validate_events(df)
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")
    
    # Save to Silver layer
    from datetime import datetime
    from ..utils.io import save_csv
    silver_file = f"{validator.silver_path}/{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    save_csv(df_clean, silver_file)
    logger.info(f"Silver layer data saved to {silver_file}")
    
    return df_clean, report


if __name__ == "__main__":
    logger.add("logs/validate_{time}.log", rotation="1 day")
    
    # Example usage
    # df = pd.read_csv("data/bronze/athletes.csv")
    # clean_df, report = validate_data(df, 'athletes')
    # print(report)
