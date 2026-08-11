import sys
sys.path.insert(0, "/app/src")
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import *

s = spark("poc-tests")
control = s.read.format("delta").load(CONTROL)
bronze = s.read.format("delta").load(BRONZE)
silver = s.read.format("delta").load(SILVER)

expected_status = {"001": "PROCESSED", "002": "PROCESSED", "003": "DUPLICATE_SKIPPED", "004": "PROCESSED", "005": "PROCESSED"}
actual_status = {r.delivery_id: r.status for r in control.select("delivery_id", "status").collect()}
assert actual_status == expected_status, actual_status
assert bronze.count() == 12, "Bronze deve conter 3+2+4+3 linhas; delivery 003 não entra"
assert bronze.filter(F.col("delivery_id") == "003").count() == 0
assert silver.count() == 5
final = {(r.week, r.id): (r.produto, int(r.valor)) for r in silver.select("week", "id", "produto", "valor").collect()}
assert final == {(1, 1): ("A", 100), (1, 2): ("B", 250), (1, 6): ("F", 600), (2, 4): ("D", 400), (2, 5): ("E", 500)}

versions = {r.delivery_id: r.silver_commit_version for r in control.filter(F.col("status") == "PROCESSED").select("delivery_id", "silver_commit_version").collect()}
def changes(delivery):
    v = versions[delivery]
    return s.read.format("delta").option("readChangeFeed", True).option("startingVersion", v).option("endingVersion", v).load(SILVER)

c1, c2, c4, c5 = changes("001"), changes("002"), changes("004"), changes("005")
assert c1.filter(F.col("_change_type") == "insert").count() == 3
assert c2.filter(F.col("_change_type") == "insert").count() == 2
rows4 = {(r.id, r._change_type, int(r.valor)) for r in c4.select("id", "_change_type", "valor").collect()}
assert rows4 == {(2, "update_preimage", 200), (2, "update_postimage", 250), (6, "insert", 600)}, rows4
assert not any(x[0] in (1, 3) for x in rows4)
rows5 = {(r.id, r._change_type) for r in c5.select("id", "_change_type").collect()}
assert rows5 == {(3, "delete")}, rows5
assert DeltaTable.forPath(s, SILVER).detail().first().properties["delta.enableChangeDataFeed"] == "true"

# Idempotência: delivery conhecida não deve criar versões nem linhas.
before = (version(s, CONTROL), version(s, BRONZE), version(s, SILVER), silver.count())
from process_delivery import process
process(2026, 1, "005", "w01_v3_delete.csv")
after = (version(s, CONTROL), version(s, BRONZE), version(s, SILVER), s.read.format("delta").load(SILVER).count())
assert before == after, (before, after)

# Time travel: depois da primeira entrega havia exatamente os 3 registros de W01.
assert s.read.format("delta").option("versionAsOf", versions["001"]).load(SILVER).count() == 3
gold = s.read.format("delta").load(GOLD)
assert {(r.week, r.total_registros, int(r.valor_total)) for r in gold.collect()} == {(1, 3, 950), (2, 2, 900)}
print("OK: 15 cenários/asserts principais, CDF, time travel, Gold e idempotência validados")
