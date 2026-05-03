from datetime import datetime, timedelta
import json
import time
import pandas as pd
from confluent_kafka import Consumer


# Kafka configuration
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',  
    'group.id': 'cdc-consumer-group',
    'auto.offset.reset': 'earliest'
})

TOPIC = "cdc.public.meteo"  # change to your topic
consumer.subscribe([TOPIC])

buffer = []

print("🟢 Listening to Debezium topic...")
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        # Decode message
        data = json.loads(msg.value().decode('utf-8'))

        payload = data.get("payload", {})
        op = payload.get("op")  # c, u, d

        # Handle operations
        if op in ("c", "u"):  # insert or update
            record = payload.get("after")
        else:
            continue
        if record is None:
            continue
        
        datee = datetime(1970, 1, 1) + timedelta(days=record["date"]) # Convert days since epoch to date
        record["date"] = datee.strftime("%Y-%m-%d")
              
        print(f"Record received at {datetime.now().strftime('%H:%M:%S')}")
        buffer.append(record)

        df = pd.DataFrame(buffer)
        df.to_csv("cdc_output.csv", mode='a', index=False,header=not pd.io.common.file_exists("cdc_output.csv"))
        print(f"💾 Saved to cdc_output.csv \n")
        
        buffer = []    
        time.sleep(30)  # Every 30 seconds

except KeyboardInterrupt:
    print("🔴 Stopping consumer...")

finally:
    # Final flush
    if buffer:
        df = pd.DataFrame(buffer)
        df.to_csv("cdc_output.csv", mode='a', index=False, header=not pd.io.common.file_exists("cdc_output.csv"))

    consumer.close()