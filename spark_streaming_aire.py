from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, FloatType, LongType

spark = SparkSession.builder.appName("StreamingAire").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Esquema de los datos que vienen de Kafka
schema = StructType([
    StructField("municipio", StringType()),
    StructField("variable", StringType()),
    StructField("valor", FloatType()),
    StructField("timestamp", LongType())
])

# Leer desde Kafka
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "sensor_aire") \
    .load()

# Procesar JSON
parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Mostrar en consola
query = parsed_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination()
