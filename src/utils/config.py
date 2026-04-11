"""Central config utilities and Spark session."""
from pyspark.sql import SparkSession
import yaml

class AppConfig:
    _instance = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if not hasattr(self, "_initialized"):
            self._initialized = True
            self.SPARK = None
            self.SPARK_APP_NAME = "AthleticsPipeline"
            self.SPARK_MASTER = "local[*]"
            self.SPARK_CONFIG = {
                "spark.sql.execution.arrow.pyspark.enabled": "true",
                # Puedes añadir más configs aquí
            }
            self._spark_config_applied = False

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
        )
        for k, v in self.SPARK_CONFIG.items():
            builder = builder.config(k, v)
        self.SPARK = builder.getOrCreate()
        self._spark_config_applied = True
        return self.SPARK

config = AppConfig()
