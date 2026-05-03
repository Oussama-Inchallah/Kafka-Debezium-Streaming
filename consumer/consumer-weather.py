from confluent_kafka import Consumer
import time
from datetime import datetime
import pandas as pd 
import json

# Kafka consumer configuration
consumer = Consumer({
                    'bootstrap.servers': 'localhost:9092',
                    'group.id': 'weather-consumer-group',
                    'auto.offset.reset': 'earliest'})

consumer.subscribe(['weather-topic'])

try:
    print("🟢​ Consuming messages from 'weather-topic'...")
    while True:
        msg = consumer.poll(1.0)  # timeout in 1 second

        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue    
        
        print(f"Received at {datetime.now().strftime('%H:%M:%S')}")
        data = json.loads(msg.value().decode('utf-8'))
        
        weather_data = {
                    "time": datetime.now().strftime('%H:%M:%S') ,
                    "city": data["name"],
                    "temp": data["main"]["temp"],
                    "humidity": data["main"]["humidity"]
                    }  
        df = pd.DataFrame([weather_data])
        df.to_csv("casa-kafka.csv", mode='a', index=False,header=not pd.io.common.file_exists("casa-kafka.csv"))
        print(f"Data Saved to casa-kafka.csv \n")  
        
        time.sleep(30)  # every 30 seconds
        
except KeyboardInterrupt:
    print("🔴​ Consumer stopped.")        
finally:
    consumer.close()