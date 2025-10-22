from kafka import KafkaConsumer
import json
import csv
import threading

# Replace with your Broker's ZeroTier IP
BROKER_IP = '10.241.219.151:9092'

# Initialize consumers for Network and Disk topics
net_consumer = KafkaConsumer(
    'topic-net',
    bootstrap_servers=["10.241.219.151"],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='consumer-group-2',
    consumer_timeout_ms=10000  # ← ADD THIS: Stop after 10 seconds of no data
)

disk_consumer = KafkaConsumer(
    'topic-disk',
    bootstrap_servers=["10.241.219.151"],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='consumer-group-2',
    consumer_timeout_ms=10000  # ← ADD THIS: Stop after 10 seconds of no data
)

def consume_net_data():
    """
    Consume network messages and save to CSV
    """
    print("Starting consumption for net_data.csv...")
    
    with open('net_data.csv', 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(['ts', 'server_id', 'net_in', 'net_out'])
        
        message_count = 0
        try:
            for message in net_consumer:
                data = message.value
                writer.writerow([data['ts'], data['server_id'], data['net_in'], data['net_out']])
                message_count += 1
                
                if message_count % 100 == 0:
                    print(f"Consumed {message_count} network messages")
        except StopIteration:
            pass  # Timeout reached
    
    net_consumer.close()
    print(f"Saved {message_count} messages to net_data.csv")

def consume_disk_data():
    """
    Consume disk messages and save to CSV
    """
    print("Starting consumption for disk_data.csv...")
    
    with open('disk_data.csv', 'w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(['ts', 'server_id', 'disk_io'])
        
        message_count = 0
        try:
            for message in disk_consumer:
                data = message.value
                writer.writerow([data['ts'], data['server_id'], data['disk_io']])
                message_count += 1
                
                if message_count % 100 == 0:
                    print(f"Consumed {message_count} disk messages")
        except StopIteration:
            pass  # Timeout reached
    
    disk_consumer.close()
    print(f"Saved {message_count} messages to disk_data.csv")

if __name__ == "__main__":
    print("Consumer 2: Processing Network and Disk metrics")
    
    # Create threads for parallel consumption
    net_thread = threading.Thread(target=consume_net_data)
    disk_thread = threading.Thread(target=consume_disk_data)
    
    # Start threads
    net_thread.start()
    disk_thread.start()
    
    # Wait for both to complete
    net_thread.join()
    disk_thread.join()
    
    print("Consumer 2 completed!")