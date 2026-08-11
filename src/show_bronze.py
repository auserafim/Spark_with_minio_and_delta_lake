from common import *
s = spark("show-bronze")
s.read.format("delta").load(BRONZE).orderBy("year", "week", "delivery_id", "id").show(100, False)
