from common import *
s = spark("validate-stack")
print("Spark", s.version)
print("Hadoop", s._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
probe = "s3a://lakehouse/_validation/plain_parquet"
s.range(3).write.mode("overwrite").parquet(probe)
assert s.read.parquet(probe).count() == 3
delta_probe = "s3a://lakehouse/_validation/delta"
s.range(2).write.format("delta").mode("overwrite").save(delta_probe)
assert s.read.format("delta").load(delta_probe).count() == 2
print("OK: MinIO + S3A + escrita/leitura Parquet + Delta Lake")
