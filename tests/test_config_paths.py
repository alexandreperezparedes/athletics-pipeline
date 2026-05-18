from pathlib import Path

from src.connectors.sinks.delta import DeltaSink
from src.etl.raw_ingestor import RawFileIngestor
from src.utils.config import AppConfig, config


def test_spark_config_uses_configured_warehouse_and_metastore(monkeypatch, tmp_path):
    project_root = tmp_path / "repo"
    warehouse = Path("custom") / "warehouse"
    metastore = Path("custom") / "metastore"
    monkeypatch.setattr("src.utils.config._PROJECT_ROOT", project_root)
    monkeypatch.setattr(
        config,
        "_pipeline_config",
        {
            "paths": {
                "warehouse": str(warehouse),
                "metastore": str(metastore),
            }
        },
    )

    spark_config = config.build_spark_config()

    assert spark_config["spark.sql.warehouse.dir"] == (project_root / warehouse).as_posix()
    assert spark_config["spark.hadoop.javax.jdo.option.ConnectionURL"] == (
        f"jdbc:derby:{(project_root / metastore).as_posix()};create=true"
    )


def test_config_path_resolves_relative_values_from_project_root(monkeypatch, tmp_path):
    project_root = tmp_path / "repo"
    monkeypatch.setattr("src.utils.config._PROJECT_ROOT", project_root)
    monkeypatch.setattr(
        config,
        "_pipeline_config",
        {"paths": {"raw": "custom/raw", "bronze": "custom/bronze"}},
    )

    assert config.path("raw") == project_root / "custom" / "raw"
    assert config.path("bronze") == project_root / "custom" / "bronze"


def test_raw_ingestor_uses_project_rooted_config_paths(monkeypatch, tmp_path):
    project_root = tmp_path / "repo"
    monkeypatch.setattr("src.utils.config._PROJECT_ROOT", project_root)
    monkeypatch.setattr(
        config,
        "_pipeline_config",
        {"paths": {"raw": "custom/raw", "bronze": "custom/bronze"}},
    )
    monkeypatch.setattr(config, "get_spark", lambda: object())

    ingestor = RawFileIngestor("athletes")

    assert ingestor._raw_dir == project_root / "custom" / "raw" / "athletes"
    assert ingestor._bronze_dir == project_root / "custom" / "bronze" / "athletes"


def test_new_app_config_defaults_warehouse_and_metastore_from_config(monkeypatch, tmp_path):
    project_root = tmp_path / "repo"
    monkeypatch.setattr("src.utils.config._PROJECT_ROOT", project_root)
    monkeypatch.setattr(
        AppConfig,
        "pipeline_config",
        property(lambda self: {"paths": {"warehouse": "wh", "metastore": "ms"}}),
    )
    AppConfig._instance = None

    try:
        fresh_config = AppConfig()

        assert (
            fresh_config.SPARK_CONFIG["spark.sql.warehouse.dir"] == (project_root / "wh").as_posix()
        )
        assert fresh_config.SPARK_CONFIG["spark.hadoop.javax.jdo.option.ConnectionURL"] == (
            f"jdbc:derby:{(project_root / 'ms').as_posix()};create=true"
        )
    finally:
        AppConfig._instance = config


def test_delta_sink_uses_active_spark_warehouse_for_named_tables(tmp_path):
    warehouse_dir = (tmp_path / "configured_warehouse").as_posix()
    saved_paths = []
    sql_statements = []

    class FakeConf:
        def get(self, key):
            assert key == "spark.sql.warehouse.dir"
            return warehouse_dir

    class FakeSpark:
        conf = FakeConf()

        def sql(self, statement):
            sql_statements.append(statement)

    class FakeWriter:
        def format(self, fmt):
            assert fmt == "delta"
            return self

        def mode(self, mode):
            assert mode == "overwrite"
            return self

        def save(self, path):
            saved_paths.append(path)

    class FakeDataFrame:
        sparkSession = FakeSpark()
        write = FakeWriter()

    result = DeltaSink().run(FakeDataFrame(), table="silver.example")

    assert result == "silver.example"
    assert saved_paths == [f"{warehouse_dir}/silver/example"]
    assert "LOCATION" in sql_statements[-1]
    assert f"{warehouse_dir}/silver/example" in sql_statements[-1]
