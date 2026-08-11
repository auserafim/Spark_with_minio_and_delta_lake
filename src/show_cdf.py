from common import *
s = spark("show-cdf")
end = version(s, SILVER)
(s.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 1).option("endingVersion", end).load(SILVER)
 .select("year", "week", "id", "produto", "valor", "_change_type", "_commit_version", "_commit_timestamp")
 .orderBy("_commit_version", "id", "_change_type").show(200, False))
