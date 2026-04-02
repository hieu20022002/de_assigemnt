import csv
import json
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC_NAME = 'events'
CSV_FILE_PATH = 'de_assessment_data.csv'

def run_producer():

    with open(CSV_FILE_PATH, mode='r', encoding='utf-8') as file:
        reader = csv.DictReader(file)
        print(f"Đang đẩy dữ liệu vào topic: {TOPIC_NAME}...")
        
        for row in reader:

            producer.send(TOPIC_NAME, value=row)

            time.sleep(0.1) 
            
        producer.flush()
        print("Hoàn thành gửi dữ liệu.")

if __name__ == "__main__":
    run_producer()