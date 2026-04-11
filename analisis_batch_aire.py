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
print("EDA: TOP 10 MUNICIPIOS CON MAYOR CONTAMINACIÓN (PM10)")
print("="*60)

# Agrupamos con más métricas: Promedio, Máximo y Conteo
resultado = df_limpio.filter(F.col("Contaminante") == "PM10") \
    .groupBy("Municipio") \
    .agg(
        F.round(F.avg("Valor"), 2).alias("Promedio"), 
        F.max("Valor").alias("Valor_Maximo"),
        F.count("Valor").alias("Total_Muestras")
    ) \
    .orderBy(F.col("Promedio").desc())

# Mostramos los resultados
resultado.show(10, truncate=False)

# Métricas generales del dataset para el video
total_registros = df_limpio.count()
print(f"Total de registros procesados tras limpieza: {total_registros}")

# 5. Finalizar
print("\nProcesamiento Batch completado exitosamente.")
spark.stop()