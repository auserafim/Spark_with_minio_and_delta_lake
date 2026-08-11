from common import *
s = spark("show-silver")
s.read.format("delta").load(SILVER).orderBy("year", "week", "id").show(100, False)
