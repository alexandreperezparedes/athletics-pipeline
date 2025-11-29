"""
Data transformation module - Silver to Gold layer.
"""
from datetime import datetime
from typing import Dict, Optional

import pandas as pd
from loguru import logger

from ..utils.io import load_config, save_csv, ensure_dir


class DataTransformer:
    """Transforms and enriches data for Gold layer (business-ready)."""
    
    def __init__(self, config_path: str = "configs/config.yaml"):
        """Initialize transformer for Gold layer."""
        self.config = load_config(config_path)
        self.gold_path = self.config['paths']['gold']
        ensure_dir(self.gold_path)
        
    def transform_athletes(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Transform athlete data for Gold layer (business-ready).
        
        Args:
            df: Validated athlete DataFrame from Silver
            
        Returns:
            Transformed DataFrame for Gold layer
        """
        logger.info(f"Transforming {len(df)} athlete records for Gold layer")
        
        df = df.copy()
        
        # Standardize names
        if 'name' in df.columns:
            df['name'] = df['name'].str.strip().str.title()
        if 'surname' in df.columns:
            df['surname'] = df['surname'].str.strip().str.title()
        
        # Create full name
        if 'name' in df.columns and 'surname' in df.columns:
            df['full_name'] = df['name'] + ' ' + df['surname']
        
        # Calculate age if birthdate available
        if 'birthdate' in df.columns:
            df['birthdate'] = pd.to_datetime(df['birthdate'], errors='coerce')
            today = pd.Timestamp.now()
            # compute days then coerce to numeric to avoid object dtype issues,
            # divide to get years and round before converting to nullable Int64
            age_days = (today - df['birthdate']).dt.days
            age_years = pd.to_numeric(age_days, errors='coerce') / 365.25
            df['age'] = age_years.round().astype('Int64')
        
        # Standardize gender
        if 'gender' in df.columns:
            df['gender'] = df['gender'].str.upper()
        
        # Standardize category
        if 'category' in df.columns:
            df['category'] = df['category'].str.upper()
        
        # Add Gold layer metadata
        df['_layer'] = 'gold'
        df['_transformed_at'] = datetime.now().isoformat()
        
        logger.info("Athlete transformation to Gold complete")
        return df
    
    def transform_performances(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Transform performance data.
        
        Args:
            df: Raw performance DataFrame
            
        Returns:
            Transformed DataFrame
        """
        logger.info(f"Transforming {len(df)} performance records")
        
        df = df.copy()
        
        # Standardize discipline names
        if 'discipline' in df.columns:
            df['discipline'] = df['discipline'].str.lower().str.strip()
        
        # Parse marks into standardized format
        if 'mark' in df.columns:
            df['mark_clean'] = df['mark'].astype(str).str.strip()
            
            # Identify discipline type (time, distance, height)
            df['discipline_type'] = df['discipline'].apply(self._get_discipline_type)
            
            # Convert marks to numeric for comparison
            df['mark_numeric'] = df.apply(
                lambda row: self._parse_mark(row['mark_clean'], row['discipline_type']), 
                axis=1
            )
        
        # Ensure valid flag
        if 'valid' not in df.columns:
            df['valid'] = True
        
        # Add transformation timestamp
        df['_transformed_at'] = datetime.now().isoformat()
        
        logger.info("Performance transformation complete")
        return df
    
    def transform_events(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Transform event data.
        
        Args:
            df: Raw event DataFrame
            
        Returns:
            Transformed DataFrame
        """
        logger.info(f"Transforming {len(df)} event records")
        
        df = df.copy()
        
        # Parse dates
        if 'date' in df.columns:
            df['date'] = pd.to_datetime(df['date'], errors='coerce')
            df['year'] = df['date'].dt.year
            df['month'] = df['date'].dt.month
            df['day_of_week'] = df['date'].dt.day_name()
        
        # Standardize type
        if 'type' in df.columns:
            df['type'] = df['type'].str.upper()
        
        # Standardize location
        if 'location' in df.columns:
            df['location'] = df['location'].str.strip().str.title()
        
        logger.info("Event transformation complete")
        return df
    
    @staticmethod
    def _get_discipline_type(discipline: str) -> str:
        """Determine discipline type."""
        distance_disciplines = ['altura', 'longitud', 'triple', 'pertiga', 
                              'peso', 'disco', 'jabalina', 'martillo']
        
        if any(d in discipline for d in distance_disciplines):
            return 'distance'
        else:
            return 'time'
    
    @staticmethod
    def _parse_mark(mark: str, discipline_type: str) -> Optional[float]:
        """
        Parse mark to numeric value.
        
        For times: convert to seconds
        For distances: extract numeric value
        """
        try:
            mark = str(mark).strip()
            
            if discipline_type == 'time':
                # Handle formats like "10.5", "1:30.5", "3:45:10.2"
                parts = mark.split(':')
                if len(parts) == 1:
                    return float(mark)
                elif len(parts) == 2:
                    return float(parts[0]) * 60 + float(parts[1])
                elif len(parts) == 3:
                    return float(parts[0]) * 3600 + float(parts[1]) * 60 + float(parts[2])
            else:
                # Extract numeric value from distance (e.g., "5.50m" -> 5.50)
                import re
                match = re.search(r'(\d+\.?\d*)', mark)
                if match:
                    return float(match.group(1))
            
            return None
        except:
            return None


def transform_data(df: pd.DataFrame, entity_type: str) -> pd.DataFrame:
    """
    Main transformation function - promotes data from Silver to Gold layer.
    
    Args:
        df: DataFrame to transform from Silver
        entity_type: Type of entity
        
    Returns:
        Transformed DataFrame for Gold layer
    """
    transformer = DataTransformer()
    
    if entity_type == 'athletes':
        df_gold = transformer.transform_athletes(df)
    elif entity_type == 'performances':
        df_gold = transformer.transform_performances(df)
    elif entity_type == 'events':
        df_gold = transformer.transform_events(df)
    else:
        raise ValueError(f"Unknown entity type: {entity_type}")
    
    # Save to Gold layer
    gold_file = f"{transformer.gold_path}/{entity_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    save_csv(df_gold, gold_file)
    logger.info(f"Gold layer data saved to {gold_file}")
    
    return df_gold


if __name__ == "__main__":
    logger.add("logs/transform_{time}.log", rotation="1 day")
    
    # Example usage
    # df = pd.read_csv("data/silver/athletes.csv")
    # transformed = transform_data(df, 'athletes')
    # print(transformed.head())
