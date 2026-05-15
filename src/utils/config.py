"""Central config utilities and Spark session."""
import os
from pathlib import Path
from typing import Optional
from pyspark.sql import SparkSession
import yaml
from dotenv import load_dotenv

load_dotenv()

# Prevent an externally-installed Spark (SPARK_HOME) from overriding the
# bundled PySpark JARs, which would cause JVM/Python version mismatches.
os.environ.pop("SPARK_HOME", None)

# Hadoop native IO on Windows requires winutils.exe + hadoop.dll at C:/hadoop/bin.
# We do NOT inherit HADOOP_HOME from the shell — it often points to a Spark
# distribution with spaces in the path, which breaks JVM argument parsing.
_HADOOP_HOME = "C:/hadoop"
_HADOOP_BIN = "C:/hadoop/bin"
if os.name == "nt" and Path(_HADOOP_HOME).exists():
    os.environ["HADOOP_HOME"] = _HADOOP_HOME
    os.environ["PATH"] = _HADOOP_BIN + os.pathsep + os.environ.get("PATH", "")

# Absolute project root — resolves correctly regardless of CWD.
# Use POSIX paths (forward slashes) so Derby's JDBC URL works on Windows.
_PROJECT_ROOT = Path(__file__).resolve().parents[2]


class AppConfig:
    _instance = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if not hasattr(self, "_initialized"):
            self._initialized = True
            self._pipeline_config = None
            self.SPARK = None
            self.SPARK_APP_NAME = "AthleticsPipeline"
            self.SPARK_MASTER = "local[*]"
            self.SPARK_CONFIG = self.build_spark_config()
            self._spark_config_applied = False

    @property
    def pipeline_config(self) -> dict:
        if self._pipeline_config is None:
            _config_path = _PROJECT_ROOT / "configs" / "config.yaml"
            with open(_config_path, "r") as f:
                self._pipeline_config = yaml.safe_load(f)
        return self._pipeline_config

    @property
    def paths(self) -> dict:
        return self.pipeline_config["paths"]

    def resolve_path(self, value: str) -> Path:
        path = Path(value)
        return path if path.is_absolute() else _PROJECT_ROOT / path

    def path(self, key: str) -> Path:
        return self.resolve_path(self.paths[key])

    def build_spark_config(self) -> dict:
        paths = self.pipeline_config.get("paths", {})
        warehouse_dir = self.resolve_path(paths.get("warehouse", "data/warehouse")).as_posix()
        metastore_dir = self.resolve_path(paths.get("metastore", "data/metastore")).as_posix()

        return {
            "spark.sql.execution.arrow.pyspark.enabled": "true",
            "spark.sql.catalogImplementation": "hive",
            "spark.sql.warehouse.dir": warehouse_dir,
            "spark.hadoop.javax.jdo.option.ConnectionURL": f"jdbc:derby:{metastore_dir};create=true",
            "spark.hadoop.javax.jdo.option.ConnectionDriverName": "org.apache.derby.jdbc.EmbeddedDriver",
            "spark.hadoop.datanucleus.autoCreateSchema": "true",
            "spark.hadoop.datanucleus.fixedDatastore": "false",
        }

    @property
    def export_profile(self) -> str:
        """Get the active export profile (sample or real)."""
        return self.pipeline_config.get("export_profile", "real")

    @property
    def exports(self) -> dict:
        """Get the exports config dict mapping profile names to paths."""
        return self.pipeline_config.get("exports", {})

    def get_export_path(self, entity_name: str, profile: Optional[str] = None) -> str:
        """
        Resolve the export destination path for an entity given the active (or specified) profile.

        Args:
            entity_name: The entity name (e.g., "sprint_trials", "encoder_sessions")
            profile: Override export profile. If None, uses self.export_profile.

        Returns:
            Full path to the export destination.
        """
        active_profile = profile or self.export_profile
        base_export_dir = self.exports.get(active_profile)
        if not base_export_dir:
            raise ValueError(
                f"Export profile '{active_profile}' not found in config. "
                f"Available profiles: {list(self.exports.keys())}"
            )
        return str(Path(base_export_dir) / entity_name)

    def get_spark(self):
        if self.SPARK:
            return self.SPARK
        active = SparkSession.getActiveSession()
        if active is not None:
            self.SPARK = active
            return self.SPARK
        builder = (
            SparkSession.builder.appName(self.SPARK_APP_NAME)
            .master(self.SPARK_MASTER)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        # Pass hadoop.dll location to the JVM — java.library.path is fixed at
        # JVM startup so os.environ["PATH"] alone is not enough on Windows.
        if os.name == "nt" and Path(_HADOOP_HOME).exists():
            builder = builder.config(
                "spark.driver.extraJavaOptions",
                f"-Djava.library.path={_HADOOP_BIN}",
            )
        for k, v in self.SPARK_CONFIG.items():
            builder = builder.config(k, v)
        try:
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
        except ImportError:
            pass
        self.SPARK = builder.getOrCreate()
        self._spark_config_applied = True
        return self.SPARK


config = AppConfig()
