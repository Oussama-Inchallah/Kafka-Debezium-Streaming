from datetime import datetime
import json
import time
import requests as rq
from confluent_kafka import Producer
from dotenv import load_dotenv
import os

# kafka Producer configuration
producer = Producer({'bootstrap.servers': 'localhost:9092'})

load_dotenv()
API_KEY = os.getenv("API_KEY") 
CITY = "Casablanca"


def collect_weather():
    url = f"https://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"    
    response = rq.get(url)
    data = response.json()
    return data


try:
    print("🟢​ Starting weather data producer...")
    while True:
        weather = collect_weather()
        data = json.dumps(weather).encode("utf-8")

        producer.produce(topic="weather-topic",
                    value= data,
                    callback=lambda err, msg: print(f"Delivered to : {msg.topic()} / partition: {msg.partition()} / offset:{msg.offset()} "
                                                    if not err else f"Error: {err}"))
        
        producer.flush()   
        print(f"Data Sent at {datetime.now().strftime('%H:%M:%S')} \n")
        time.sleep(10)  # every 10 seconds 

except KeyboardInterrupt:
    print("🔴​ Producer stopped.")
        