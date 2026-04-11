from pyspark.sql import SparkSession, functions as F

# 1. Iniciar sesión de Spark
spark = SparkSession.builder.appName('Tarea3_Batch_Aire').getOrCreate()

# 2. Cargar el dataset desde HDFS
path = "hdfs://localhost:9000/Tarea3_Aire/calidad_aire.csv"
df = spark.read.format('csv').option('header','true').option('inferSchema', 'true').load(path)

# 3. Limpieza y Transformación (Ajustado a los nombres reales)
# Cambiamos "Municipio" por "Nombre del municipio" y "Valor" por "Concentración"
df_limpio = df.select(
    F.col("Nombre del municipio").alias("Municipio"),
    F.col("Nombre de la estación").alias("Estacion"),
    F.col("Variable").alias("Contaminante"),
    F.col("Concentración").alias("Valor"),
    F.col("Unidades").alias("Unidad")
).filter(F.col("Valor").isNotNull())

# 4. Análisis Exploratorio (EDA)
print("\n" + "="*60)
print("ANÁLISIS DE CALIDAD DEL AIRE EN COLOMBIA - PROMEDIOS")
print("="*60)

# Agrupamos por municipio para calcular el promedio de concentración
resultado = df_limpio.groupBy("Municipio") \
    .agg(F.avg("Valor").alias("Media_Contaminante"), 
         F.count("Valor").alias("Num_Mediciones")) \
    .orderBy(F.col("Media_Contaminante").desc())

# Mostramos los resultados
resultado.show(10, truncate=False)

# 5. Finalizar
print("\nProcesamiento Batch completado exitosamente.")
spark.stop()