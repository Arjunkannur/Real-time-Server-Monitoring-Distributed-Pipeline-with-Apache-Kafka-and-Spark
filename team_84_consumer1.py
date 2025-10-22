from kafka import KafkaConsumer
import json
import csv

# Replace with your Broker's ZeroTier IP
BROKER_IP = '10.241.219.151:9092'

# Initialize consumers for CPU and Memory topics
cpu_consumer = KafkaConsumer(
    'topic-cpu',
    bootstrap_servers=['10.241.219.151'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='consumer-group-1',
    consumer_timeout_ms=10000  # ← ADD THIS: Stop after 10 seconds of no data
)

mem_consumer = KafkaConsumer(
    'topic-mem',
    bootstrap_servers=['10.241.219.151'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='consumer-group-1',
    consumer_timeout_ms=10000  # ← ADD THIS: Stop after 10 seconds of no data
)

def consume_and_save(consumer, output_file, field_name):
    """
    Consume messages and save to CSV
    """
    print(f"Starting consumption for {output_file}...")
    
    with open(output_file, 'w', newline='') as file:
        writer = csv.writer(file)
        
        # Write header based on topic
        if field_name == 'cpu_pct':
            writer.writerow(['ts', 'server_id', 'cpu_pct'])
        else:
            writer.writerow(['ts', 'server_id', 'mem_pct'])
        
        message_count = 0
        try:
            for message in consumer:
                data = message.value
                
                if field_name == 'cpu_pct':
                    writer.writerow([data['ts'], data['server_id'], data['cpu_pct']])
                else:
                    writer.writerow([data['ts'], data['server_id'], data['mem_pct']])
                
                message_count += 1
                
                if message_count % 100 == 0:
                    print(f"Consumed {message_count} messages for {output_file}")
        except StopIteration:
            pass  # Timeout reached, stop consuming
    
    consumer.close()
    print(f"Saved {message_count} messages to {output_file}")

if __name__ == "__main__":
    import threading
    
    print("Consumer 1: Processing CPU and Memory metrics")
    
    # Create threads for parallel consumption
    cpu_thread = threading.Thread(target=consume_and_save, args=(cpu_consumer, 'cpu_data.csv', 'cpu_pct'))
    mem_thread = threading.Thread(target=consume_and_save, args=(mem_consumer, 'mem_data.csv', 'mem_pct'))
    
    # Start threads
    cpu_thread.start()
    mem_thread.start()
    
    # Wait for both to complete
    cpu_thread.join()
    mem_thread.join()
    
    print("Consumer 1 completed!")
