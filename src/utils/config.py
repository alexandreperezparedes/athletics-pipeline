"""Central config utilities and Spark session."""
import os
from pathlib import Path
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
_PROJECT_ROOT  = Path(__file__).resolve().parents[2]
_WAREHOUSE_DIR = (_PROJECT_ROOT / "data" / "warehouse").as_posix()
_METASTORE_DIR = (_PROJECT_ROOT / "data" / "metastore").as_posix()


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
            self.SPARK_CONFIG = {
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                "spark.sql.catalogImplementation": "hive",
                "spark.sql.warehouse.dir": _WAREHOUSE_DIR,
                "spark.hadoop.javax.jdo.option.ConnectionURL": f"jdbc:derby:{_METASTORE_DIR};create=true",
                "spark.hadoop.javax.jdo.option.ConnectionDriverName": "org.apache.derby.jdbc.EmbeddedDriver",
                "spark.hadoop.datanucleus.autoCreateSchema": "true",
                "spark.hadoop.datanucleus.fixedDatastore": "false",
            }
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

    def load_from_yaml(self, path):
        with open(path, "r") as f:
            config = yaml.safe_load(f)
        self.SPARK_APP_NAME = config.get("app_name", self.SPARK_APP_NAME)
        self.SPARK_MASTER = config.get("master", self.SPARK_MASTER)
        spark_conf = config.get("spark_config", {})
        for k, v in spark_conf.items():
            self.SPARK_CONFIG[k] = v

    def get_spark(self):
        if self.SPARK:
            return self.SPARK
        active = SparkSession.getActiveSession()
        if active is not None:
            self.SPARK = active
            return self.SPARK
        builder = (
            SparkSession.builder
            .appName(self.SPARK_APP_NAME)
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
