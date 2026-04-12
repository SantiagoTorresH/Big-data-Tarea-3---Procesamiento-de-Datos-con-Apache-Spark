from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, count
from pyspark.sql.types import StructType, StructField, StringType, FloatType, LongType

spark = SparkSession.builder.appName("StreamingAireAnalitica").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Esquema de los datos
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

# ANALÍTICA EN TIEMPO REAL: Calcular promedio y conteo por municipio

stats_df = parsed_df.groupBy("municipio") \
    .agg(avg("valor").alias("Promedio_Concentracion"), 
         count("valor").alias("Total_Mediciones"))

# Mostrar en consola (Modo 'complete' para ver la tabla actualizándose)
query = stats_df.writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

query.awaitTermination()