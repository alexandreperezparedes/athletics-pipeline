"""
I/O utilities for reading and writing data files.
"""
import json
import datetime
from typing import Callable
try:
    import numpy as np
except Exception:
    np = None
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import pandas as pd
import yaml
from loguru import logger


def load_config(config_path: str = "configs/config.yaml") -> Dict[str, Any]:
    """
    Load YAML configuration file.
    
    Args:
        config_path: Path to config file
        
    Returns:
        Dictionary with configuration
    """
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
        logger.info(f"Configuration loaded from {config_path}")
        return config
    except Exception as e:
        logger.error(f"Error loading config: {e}")
        raise


def load_json(file_path: str) -> Dict[str, Any]:
    """Load JSON file."""
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        logger.info(f"JSON loaded from {file_path}")
        return data
    except Exception as e:
        logger.error(f"Error loading JSON: {e}")
        raise


def save_json(data: Dict[str, Any], file_path: str, indent: int = 2) -> None:
    """Save data to JSON file."""
    try:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        def _json_default(o: Any):
            # pandas / datetime
            try:
                import pandas as _pd
            except Exception:
                _pd = None

            if _pd is not None and isinstance(o, _pd.Timestamp):
                return o.isoformat()
            if isinstance(o, (datetime.datetime, datetime.date)):
                return o.isoformat()
            # numpy types
            if np is not None:
                if isinstance(o, (np.integer, np.floating)):
                    return o.item()
                if isinstance(o, np.ndarray):
                    return o.tolist()
            # pandas nullable integers/arrays
            try:
                # Handle pandas NA types by converting to native python
                import pandas as _pd2
                if _pd2 is not None and isinstance(o, (_pd2.Interval,)):
                    return str(o)
            except Exception:
                pass
            # Fallback to string
            return str(o)

        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=indent, ensure_ascii=False, default=_json_default)
        logger.info(f"JSON saved to {file_path}")
    except Exception as e:
        logger.error(f"Error saving JSON: {e}")
        raise


def load_csv(file_path: str, **kwargs) -> pd.DataFrame:
    """
    Load CSV file into DataFrame.
    
    Args:
        file_path: Path to CSV file
        **kwargs: Additional arguments for pd.read_csv
        
    Returns:
        DataFrame with data
    """
    try:
        df = pd.read_csv(file_path, **kwargs)
        logger.info(f"CSV loaded from {file_path} ({len(df)} rows)")
        return df
    except Exception as e:
        logger.error(f"Error loading CSV: {e}")
        raise


def save_csv(df: pd.DataFrame, file_path: str, **kwargs) -> None:
    """Save DataFrame to CSV file."""
    try:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        df.to_csv(file_path, index=False, **kwargs)
        logger.info(f"CSV saved to {file_path} ({len(df)} rows)")
    except Exception as e:
        logger.error(f"Error saving CSV: {e}")
        raise


def load_excel(file_path: str, sheet_name: Union[str, int] = 0, **kwargs) -> pd.DataFrame:
    """Load Excel file into DataFrame."""
    try:
        df = pd.read_excel(file_path, sheet_name=sheet_name, **kwargs)
        logger.info(f"Excel loaded from {file_path} ({len(df)} rows)")
        return df
    except Exception as e:
        logger.error(f"Error loading Excel: {e}")
        raise


def save_excel(df: pd.DataFrame, file_path: str, sheet_name: str = "Sheet1", **kwargs) -> None:
    """Save DataFrame to Excel file."""
    try:
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        df.to_excel(file_path, sheet_name=sheet_name, index=False, **kwargs)
        logger.info(f"Excel saved to {file_path} ({len(df)} rows)")
    except Exception as e:
        logger.error(f"Error saving Excel: {e}")
        raise


def ensure_dir(directory: str) -> None:
    """Ensure directory exists, create if not."""
    Path(directory).mkdir(parents=True, exist_ok=True)
    logger.debug(f"Directory ensured: {directory}")


def list_files(directory: str, extension: Optional[str] = None) -> List[str]:
    """
    List files in directory.
    
    Args:
        directory: Directory path
        extension: Filter by extension (e.g., '.csv')
        
    Returns:
        List of file paths
    """
    path = Path(directory)
    if not path.exists():
        logger.warning(f"Directory does not exist: {directory}")
        return []
    
    if extension:
        files = list(path.glob(f"*{extension}"))
    else:
        files = list(path.glob("*"))
    
    files = [str(f) for f in files if f.is_file()]
    logger.info(f"Found {len(files)} files in {directory}")
    return files
