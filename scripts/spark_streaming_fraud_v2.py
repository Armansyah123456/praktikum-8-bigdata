from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
.appName("FraudDetection") \
.getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema=StructType([
StructField("nama",StringType()),
StructField("rekening",StringType()),
StructField("jumlah",IntegerType()),
StructField("lokasi",StringType())
])

df = spark.readStream.format("kafka") \
.option("kafka.bootstrap.servers","localhost:9092") \
.option("subscribe","bank_topic") \
.option("startingOffsets","earliest") \
.load()

parsed=df.selectExpr("CAST(value AS STRING)") \
.select(from_json(col("value"),schema).alias("data")) \
.select("data.*")

fraud=parsed.withColumn(
"status",
when(col("jumlah")>50000000,"FRAUD")
.when(col("lokasi")=="Luar Negeri","FRAUD")
.otherwise("NORMAL")
)

query=fraud.writeStream \
.outputMode("append") \
.format("parquet") \
.option("path","stream_data/realtime_output") \
.option("checkpointLocation","data/checkpoints") \
.start()

query.awaitTermination()
