
from kafka import KafkaProducer
import csv
import json
import time
import os

# broker IP
BROKER_IP = '10.241.219.151:9092'

producer = KafkaProducer(
    bootstrap_servers=[BROKER_IP],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def send_metrics(csv_file_path):
    print(f"Starting to read dataset: {csv_file_path}")
    
    try:
        with open(csv_file_path, 'r') as file:
            csv_reader = csv.DictReader(file)
            
            record_count = 0
            for row in csv_reader:
                timestamp = row['ts']
                server_id = row['server_id']
                
                cpu_data = {
                    'ts': timestamp,
                    'server_id': server_id,
                    'cpu_pct': float(row['cpu_pct'])
                }
                producer.send('topic-cpu', value=cpu_data)
                
                mem_data = {
                    'ts': timestamp,
                    'server_id': server_id,
                    'mem_pct': float(row['mem_pct'])
                }
                producer.send('topic-mem', value=mem_data)
                
                net_data = {
                    'ts': timestamp,
                    'server_id': server_id,
                    'net_in': float(row['net_in']),
                    'net_out': float(row['net_out'])
                }
                producer.send('topic-net', value=net_data)
                
                disk_data = {
                    'ts': timestamp,
                    'server_id': server_id,
                    'disk_io': float(row['disk_io'])
                }
                producer.send('topic-disk', value=disk_data)
                
                record_count += 1
                
                if record_count % 100 == 0:
                    print(f"Sent {record_count} records...")
        
        producer.flush()
        print(f"\n\u2713 Successfully sent {record_count} records to all topics!")
        
    except FileNotFoundError:
        print(f"ERROR: File '{csv_file_path}' not found!")
        print(f"Current directory: {os.getcwd()}")
        print(f"Files available: {os.listdir('.')}")
    except Exception as e:
        print(f"ERROR: {e}")
    finally:
        producer.close()
        print("Producer closed.")

if __name__ == "__main__":
    dataset_path = 'server_metrics.csv'
    
    print("="*50)
    print("Kafka Producer - Team 84")
    print("="*50)
    print(f"Broker: {BROKER_IP}")
    print(f"Dataset: {dataset_path}")
    print("="*50)
    
    send_metrics(dataset_path)
    
    
