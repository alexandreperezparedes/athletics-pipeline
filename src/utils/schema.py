"""
Schema validation utilities.
"""
import json
from typing import Any, Dict, List, Tuple

import jsonschema
from jsonschema import validate, ValidationError
from loguru import logger


class SchemaValidator:
    """Validator for data schemas."""
    
    def __init__(self, schema_path: str):
        """
        Initialize validator with schema.
        
        Args:
            schema_path: Path to JSON schema file
        """
        self.schema_path = schema_path
        self.schema = self._load_schema()
        
    def _load_schema(self) -> Dict[str, Any]:
        """Load JSON schema from file."""
        try:
            with open(self.schema_path, 'r', encoding='utf-8') as f:
                schema = json.load(f)
            logger.info(f"Schema loaded from {self.schema_path}")
            return schema
        except Exception as e:
            logger.error(f"Error loading schema: {e}")
            raise
    
    def validate(self, data: Dict[str, Any], entity_type: str) -> Tuple[bool, List[str]]:
        """
        Validate data against schema.
        
        Args:
            data: Data to validate
            entity_type: Type of entity (athlete, event, performance)
            
        Returns:
            Tuple of (is_valid, list of errors)
        """
        errors = []
        
        if entity_type not in self.schema.get('properties', {}):
            errors.append(f"Unknown entity type: {entity_type}")
            return False, errors
        
        entity_schema = self.schema['properties'][entity_type]
        
        try:
            validate(instance=data, schema=entity_schema)
            logger.debug(f"Validation passed for {entity_type}")
            return True, []
        except ValidationError as e:
            error_msg = f"Validation error: {e.message}"
            errors.append(error_msg)
            logger.warning(error_msg)
            return False, errors
    
    def validate_batch(self, data_list: List[Dict[str, Any]], 
                      entity_type: str) -> Tuple[int, int, List[Dict[str, Any]]]:
        """
        Validate multiple records.
        
        Args:
            data_list: List of data dictionaries
            entity_type: Type of entity
            
        Returns:
            Tuple of (valid_count, invalid_count, error_details)
        """
        valid_count = 0
        invalid_count = 0
        error_details = []
        
        for idx, data in enumerate(data_list):
            is_valid, errors = self.validate(data, entity_type)
            
            if is_valid:
                valid_count += 1
            else:
                invalid_count += 1
                error_details.append({
                    'index': idx,
                    'data': data,
                    'errors': errors
                })
        
        logger.info(f"Batch validation: {valid_count} valid, {invalid_count} invalid")
        return valid_count, invalid_count, error_details


def validate_dataframe_schema(df, required_columns: List[str]) -> Tuple[bool, List[str]]:
    """
    Validate DataFrame has required columns.
    
    Args:
        df: pandas DataFrame
        required_columns: List of required column names
        
    Returns:
        Tuple of (is_valid, list of missing columns)
    """
    missing_columns = [col for col in required_columns if col not in df.columns]
    
    if missing_columns:
        logger.warning(f"Missing columns: {missing_columns}")
        return False, missing_columns
    
    logger.debug("DataFrame schema validation passed")
    return True, []


def get_schema_info(schema_path: str) -> Dict[str, Any]:
    """
    Get information about schema structure.
    
    Args:
        schema_path: Path to schema file
        
    Returns:
        Dictionary with schema information
    """
    try:
        with open(schema_path, 'r', encoding='utf-8') as f:
            schema = json.load(f)
        
        info = {
            'title': schema.get('title', 'Unknown'),
            'description': schema.get('description', ''),
            'entity_types': list(schema.get('properties', {}).keys())
        }
        
        return info
    except Exception as e:
        logger.error(f"Error reading schema info: {e}")
        raise
