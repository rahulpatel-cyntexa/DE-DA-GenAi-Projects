import sys, os
import pytest
import pyspark
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))


def pytest_report_header(config):
    return f"Backend: local PySpark {pyspark.__version__} (master=local[1]), no Databricks cluster"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("rules-tests")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()