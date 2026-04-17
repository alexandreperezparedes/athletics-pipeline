"""
Orchestration flows package.

This package re-exports the main entry point from the flows.py module.
Note: flows.py exists at the same level as this package. When both are present,
Python resolves the package first. This __init__.py delegates to flows.py's main and _run_pipeline.
"""

# Avoid circular import by importing the parent module's content
# using importlib to load flows.py directly
import importlib.util
from pathlib import Path

# Get flows.py from parent directory
_flows_module_path = Path(__file__).parent.parent / "flows.py"

# Load the module from the file directly to avoid package/module name collision
_spec = importlib.util.spec_from_file_location("_flows_cli", str(_flows_module_path))
_flows_cli = importlib.util.module_from_spec(_spec)

# Execute the module (this will trigger imports)
_spec.loader.exec_module(_flows_cli)

_run_pipeline = _flows_cli._run_pipeline
main = _flows_cli.main
export_data = _flows_cli.export_data
ingest_data = _flows_cli.ingest_data
validate_data = _flows_cli.validate_data
transform_data = _flows_cli.transform_data
DeltaSink = _flows_cli.DeltaSink

__all__ = ["_run_pipeline", "main", "export_data", "ingest_data", "validate_data", "transform_data", "DeltaSink"]
