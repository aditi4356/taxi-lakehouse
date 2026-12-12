from pyspark.sql import SparkSession

ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"

spark = (SparkSession.builder
    .appName("smoke-test")
    .config("spark.jars.packages", ICEBERG)
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", "warehouse")
    .getOrCreate())

print("\nSpark version:", spark.version)

spark.sql("CREATE NAMESPACE IF NOT EXISTS local.smoke")

df = spark.createDataFrame([(1, "alpha"), (2, "beta")], ["id", "label"])
df.writeTo("local.smoke.trial").using("iceberg").createOrReplace()

print("\nrows read back:")
spark.sql("SELECT * FROM local.smoke.trial").show()

print("snapshot metadata - proves it is really Iceberg, not parquet:")
spark.sql("SELECT snapshot_id, operation FROM local.smoke.trial.snapshots").show()

print("\nALL GOOD - python, java, spark and iceberg all agree\n")
spark.stop()
