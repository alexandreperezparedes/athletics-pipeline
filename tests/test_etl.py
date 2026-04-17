"""
Unit tests for ETL modules (PySpark version).
"""
import sys
import pytest
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.etl.transform import DataTransformer
from src.etl.validate import DataValidator
from src.etl.ingest import DataIngestor
from src.utils.config import config
import pyspark.sql.functions as sf


class TestDataTransformer:
    """Tests for DataTransformer class with PySpark."""
    
    def test_transform_athletes(self):
        """Test athlete transformation with Spark."""
        spark = config.get_spark()
        
        # Sample data
        data = [
            ('A001', '  juan  ', 'garcia', 'm', 'Jumper'),
            ('A002', 'MARIA', 'LOPEZ', 'f', 'Sprinter')
        ]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short', 'profile'])
        
        transformer = DataTransformer()
        result = transformer.transform_athletes(df)
        
        # Check standardization
        first_row = result.filter(result.id == 'A001').first()
        assert first_row['name'] == 'Juan'
        assert first_row['lastname'] == 'Garcia'
        assert first_row['gender_short'] == 'M'
        assert 'full_name' in result.columns
        assert first_row['full_name'] == 'Juan Garcia'
        
    def test_transform_adds_metadata(self):
        """Test that transformation adds Gold layer metadata."""
        spark = config.get_spark()

        data = [('A001', 'test', 'user', 'm', 'Runner')]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short', 'profile'])

        transformer = DataTransformer()
        result = transformer.transform_athletes(df)

        assert '_layer' in result.columns
        assert '_transformed_at' in result.columns
        assert result.first()['_layer'] == 'gold'

    def test_transform_data_does_not_write_csv(self):
        """transform_data must not write any CSV files as a side-effect."""
        import glob
        from src.etl.transform import transform_data

        spark = config.get_spark()
        data = [('A001', 'test', 'user', 'f', 'Runner')]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short', 'profile'])
        df = df.withColumn('_layer', sf.lit('silver'))

        files_before = set(glob.glob("data/gold/*.csv"))
        transform_data(df, 'athletes')
        files_after = set(glob.glob("data/gold/*.csv"))

        assert files_before == files_after

    def test_transformer_run_method_returns_dataframe(self):
        from pyspark.sql import DataFrame
        spark = config.get_spark()
        data = [('A001', 'juan', 'garcia', 'm', 'Jumper')]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short', 'profile'])
        transformer = DataTransformer()
        result = transformer.run(df, 'athletes')
        assert isinstance(result, DataFrame)
        assert result.first()['_layer'] == 'gold'
        assert result.first()['name'] == 'Juan'


class TestDataValidator:
    """Tests for DataValidator class with PySpark."""
    
    def test_validate_athletes_removes_duplicates(self):
        """Test that validation removes duplicate athlete IDs."""
        spark = config.get_spark()
        
        # Data with duplicates
        data = [
            ('A001', 'john', 'doe', 'm'),
            ('A001', 'john', 'doe', 'm'),  # duplicate
            ('A002', 'jane', 'smith', 'f')
        ]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])
        
        validator = DataValidator()
        result, report = validator.validate_athletes(df)
        
        assert result.count() == 2  # duplicates removed
        assert report['total_records'] == 3
        assert report['valid_records'] == 2
        
    def test_validate_adds_metadata(self):
        """Test that validation adds Silver layer metadata."""
        spark = config.get_spark()

        data = [('A001', 'test', 'user', 'f')]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])

        validator = DataValidator()
        result, report = validator.validate_athletes(df)

        assert '_layer' in result.columns
        assert '_validated_at' in result.columns
        assert result.first()['_layer'] == 'silver'

    def test_validate_data_does_not_write_csv(self):
        """validate_data must not write any CSV files as a side-effect."""
        import glob
        from src.etl.validate import validate_data

        spark = config.get_spark()
        data = [('A001', 'test', 'user', 'f')]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])

        files_before = set(glob.glob("data/silver/*.csv"))
        validate_data(df, 'athletes')
        files_after = set(glob.glob("data/silver/*.csv"))

        assert files_before == files_after

    def test_validator_run_method_returns_dataframe(self):
        from pyspark.sql import DataFrame
        spark = config.get_spark()
        data = [('A001', 'john', 'doe', 'm')]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])
        validator = DataValidator()
        result = validator.run(df, 'athletes')
        assert isinstance(result, DataFrame)
        assert result.first()['_layer'] == 'silver'

    def test_validate_data_returns_dataframe_not_tuple(self):
        from src.etl.validate import validate_data
        from pyspark.sql import DataFrame
        spark = config.get_spark()
        data = [('A001', 'john', 'doe', 'm')]
        df = spark.createDataFrame(data, ['id', 'name', 'lastname', 'gender_short'])
        result = validate_data(df, 'athletes')
        assert isinstance(result, DataFrame)


class TestDataIngestor:
    """Tests for DataIngestor with PySpark."""
    
    def test_ingest_csv_returns_spark_dataframe(self):
        """Test that CSV ingestion returns a Spark DataFrame."""
        sample = Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv"
        
        ingestor = DataIngestor()
        # Use ingest_with_connector with write_to_bronze=False to avoid Hadoop native issues on Windows
        result = ingestor.ingest_with_connector(str(sample), 'athletes', 'csv', write_to_bronze=False)
        
        # Verify it's a Spark DataFrame
        from pyspark.sql import DataFrame
        assert isinstance(result, DataFrame)
        assert result.count() > 0
        assert '_layer' in result.columns


class TestDataExporter:
    """Tests for DataExporter class."""

    def test_export_to_delta_does_not_exist(self):
        """Delta is no longer an export format — it is the pipeline's native storage."""
        from src.etl.export import DataExporter
        assert not hasattr(DataExporter, 'export_to_delta')


class TestRunPipeline:
    """Tests for the _run_pipeline orchestration function."""

    def test_run_pipeline_writes_silver_delta_table(self):
        """After running the pipeline, silver.<entity> Delta table must exist."""
        from pathlib import Path
        from src.orchestration.flows import _run_pipeline

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=False)

        spark = config.get_spark()
        assert spark.catalog.tableExists("silver.athletes")

    def test_run_pipeline_writes_gold_delta_table(self):
        """After running the pipeline, gold.<entity> Delta table must exist."""
        from pathlib import Path
        from src.orchestration.flows import _run_pipeline

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=False)

        spark = config.get_spark()
        assert spark.catalog.tableExists("gold.athletes")

    def test_run_pipeline_does_not_export_by_default(self, monkeypatch):
        """export=False (default) must not call export_data."""
        from pathlib import Path
        import src.orchestration.flows as flows_module
        from src.orchestration.flows import _run_pipeline

        export_calls = []
        monkeypatch.setattr(flows_module, "export_data", lambda *a, **kw: export_calls.append(a) or {})

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=False)

        assert export_calls == []

    def test_run_pipeline_exports_when_requested(self, monkeypatch):
        """export=True must call export_data exactly once."""
        from pathlib import Path
        import src.orchestration.flows as flows_module
        from src.orchestration.flows import _run_pipeline

        export_calls = []
        monkeypatch.setattr(flows_module, "export_data", lambda *a, **kw: export_calls.append(a) or {})

        source = str(Path(__file__).parent.parent / "data" / "sample" / "athletes_sample.csv")
        _run_pipeline("athletes", source=source, export=True)

        assert len(export_calls) == 1


if __name__ == "__main__":
    pytest.main([__file__, '-v'])
