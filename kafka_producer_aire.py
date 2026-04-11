import time
import json
import pandas as pd
from kafka import KafkaProducer

# Configurar el productor
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

print("Iniciando simulación de datos de aire en tiempo real...")

# Leeremos solo una parte del archivo para no saturar la memoria
# o puedes usar el archivo completo si prefieres
df = pd.read_csv('/tmp/aire.csv', chunksize=1)

for chunk in df:
    for index, row in chunk.iterrows():
        data = {
            "municipio": row['Nombre del municipio'],
            "variable": row['Variable'],
            "valor": float(row['Concentración']) if row['Concentración'] else 0,
            "timestamp": int(time.time())
        }
        producer.send('sensor_aire', value=data)
        print(f"Enviado a Kafka: {data['municipio']} -> {data['valor']}")
        time.sleep(0.5) # Enviamos un dato cada medio segundo

