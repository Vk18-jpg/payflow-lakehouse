"""Local Spark defaults for the 8 GB development machine."""
import os
import sys
from pathlib import Path


def session():
    from pyspark.sql import SparkSession
    if os.name == "nt":
        # spark-class2.cmd does not quote its temporary output path.
        import pyspark
        Path("data/spark-temp").mkdir(parents=True, exist_ok=True)
        os.environ["TEMP"] = r"data\spark-temp"
        os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).parent)
        os.environ["PATH"] = str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"]
    os.environ["PYSPARK_PYTHON"] = "python" if os.name == "nt" else sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    jars = [Path("data/spark-jars") / f"{name}-3.3.2.jar"
            for name in ("delta-spark_2.12", "delta-storage")]
    spark = (SparkSession.builder.master("local[2]").appName("PayFlow Bronze")
             .config("spark.driver.extraClassPath", os.pathsep.join(str(p.resolve()) for p in jars))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.driver.memory", "1g")
             .config("spark.ui.showConsoleProgress", "false").config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.warehouse.dir", Path("data/warehouse").resolve().as_uri())
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


