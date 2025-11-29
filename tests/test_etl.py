"""
Unit tests for ETL modules.
"""
import os
import sys
from pathlib import Path

import pytest
import pandas as pd

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.etl.transform import DataTransformer
from src.utils.schema import validate_dataframe_schema


class TestDataTransformer:
    """Tests for DataTransformer class."""
    
    def test_transform_athletes(self):
        """Test athlete transformation."""
        # Sample data
        data = {
            'id': ['A001', 'A002'],
            'name': ['  juan  ', 'MARIA'],
            'surname': ['garcia', 'LOPEZ'],
            'category': ['sub16', 'senior'],
            'gender': ['m', 'f']
        }
        df = pd.DataFrame(data)
        
        transformer = DataTransformer()
        result = transformer.transform_athletes(df)
        
        # Check standardization
        assert result['name'].iloc[0] == 'Juan'
        assert result['surname'].iloc[0] == 'Garcia'
        assert result['category'].iloc[0] == 'SUB16'
        assert result['gender'].iloc[0] == 'M'
        assert 'full_name' in result.columns
    
    def test_parse_time_mark(self):
        """Test time mark parsing."""
        transformer = DataTransformer()
        
        # Test simple seconds
        assert transformer._parse_mark('10.5', 'time') == 10.5
        
        # Test minutes:seconds
        assert transformer._parse_mark('1:30.5', 'time') == 90.5
        
        # Test hours:minutes:seconds
        assert transformer._parse_mark('1:05:30', 'time') == 3930.0
    
    def test_parse_distance_mark(self):
        """Test distance mark parsing."""
        transformer = DataTransformer()
        
        assert transformer._parse_mark('5.50m', 'distance') == 5.50
        assert transformer._parse_mark('45.32', 'distance') == 45.32


class TestSchemaValidation:
    """Tests for schema validation."""
    
    def test_validate_dataframe_schema(self):
        """Test DataFrame schema validation."""
        df = pd.DataFrame({
            'id': [1, 2],
            'name': ['Test', 'Test2'],
            'value': [10, 20]
        })
        
        # Should pass
        is_valid, missing = validate_dataframe_schema(df, ['id', 'name'])
        assert is_valid
        assert len(missing) == 0
        
        # Should fail
        is_valid, missing = validate_dataframe_schema(df, ['id', 'missing_col'])
        assert not is_valid
        assert 'missing_col' in missing


if __name__ == "__main__":
    pytest.main([__file__, '-v'])
