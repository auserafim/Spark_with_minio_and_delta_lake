from common import *
s = spark("show-history")
for name, path in [("CONTROL", CONTROL), ("BRONZE", BRONZE), ("SILVER", SILVER), ("GOLD", GOLD)]:
    print(f"\n{name} — versionamento independente")
    DeltaTable.forPath(s, path).history().select("version", "timestamp", "operation", "operationParameters").show(100, False)
print("\nTIME TRAVEL SILVER v1 e versão atual")
for v in sorted(set([1, version(s, SILVER)])):
    print(f"Silver version {v}")
    s.read.format("delta").option("versionAsOf", v).load(SILVER).orderBy("year", "week", "id").show(100, False)
