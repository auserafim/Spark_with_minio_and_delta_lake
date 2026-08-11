import os
from pyspark.sql import SparkSession, types as T
from delta.tables import DeltaTable

CONTROL = "s3a://lakehouse/control/deliveries"
BRONZE = "s3a://lakehouse/bronze/vendas"
SILVER = "s3a://lakehouse/silver/vendas"
GOLD = "s3a://lakehouse/gold/features_semanais"
BUSINESS_SCHEMA = T.StructType([
    T.StructField("id", T.LongType(), False),
    T.StructField("produto", T.StringType(), True),
    T.StructField("valor", T.DecimalType(18, 2), True),
])
CONTROL_SCHEMA = T.StructType([
    T.StructField("year", T.IntegerType(), False), T.StructField("week", T.IntegerType(), False),
    T.StructField("delivery_id", T.StringType(), False), T.StructField("source_file", T.StringType(), False),
    T.StructField("file_hash", T.StringType(), True), T.StructField("arrival_timestamp", T.TimestampType(), False),
    T.StructField("status", T.StringType(), False), T.StructField("bronze_commit_version", T.LongType(), True),
    T.StructField("silver_commit_version", T.LongType(), True), T.StructField("message", T.StringType(), True),
])

def spark(app="delta-cdf-poc"):
    session = (SparkSession.builder.appName(app)
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .getOrCreate())
    session.sparkContext.setLogLevel("WARN")
    return session

def exists(spark, path):
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(path), spark._jsc.hadoopConfiguration())
    return fs.exists(jvm.org.apache.hadoop.fs.Path(path))

def version(spark, path):
    return None if not exists(spark, path) else DeltaTable.forPath(spark, path).history(1).select("version").first()[0]

def sha256_s3(spark, path):
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(path), spark._jsc.hadoopConfiguration())
    stream = fs.open(jvm.org.apache.hadoop.fs.Path(path))
    try:
        # O digest roda na JVM: evita a semântica copy-in/copy-out de byte[] do Py4J.
        return jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream)
    finally:
        stream.close()

def append_control(spark, values):
    spark.createDataFrame([values], CONTROL_SCHEMA).write.format("delta").mode("append").save(CONTROL)

def change_counts(cdf):
    return {r["_change_type"]: r["count"] for r in cdf.groupBy("_change_type").count().collect()}
