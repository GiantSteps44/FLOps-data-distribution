import pika
from pika.exceptions import NackError, UnroutableError
from utils import data_batch_formatter, data_batch_finder, split_data
from prometheus_client import start_http_server, Histogram
from pika_prometheus import InstrumentedBlockingConnection
import pickle
import time
import datetime
import requests
import zlib

TOPIC_NAMES = []
NUMBER_OF_DATA_BATCHES = 8
ClientList = []
location_queues = []
METRICS_PORT = 8030

COMBINED_LATENCY = Histogram(
    'amqp_serialize_compress_latency_seconds',
    'Combined serializize + compress latency',
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5)
)

def get_connection():
    """Create and return a RabbitMQ connection and channel"""
    credentials = pika.PlainCredentials('guest', 'guest')
    parameters = pika.ConnectionParameters(
        host='127.0.0.1',
        port=5672,
        credentials=credentials
    )
    connection = InstrumentedBlockingConnection(parameters)
    channel = connection.channel()
    channel.confirm_delivery()
    return connection, channel

def send_to_queue(msg):
    """Send messages to different queues"""
    # Get connection and channel
    connection, channel = get_connection()
    NUMBER_OF_DATA_BATCHES = get_queues()
    try:
        # Get data batches
        print(f"NUMBER_OF_DATA_BATCHES: {NUMBER_OF_DATA_BATCHES}")
        data_batches = data_batch_finder("Delivery-server/")
        MLdataList = []
        for data_batch in data_batches:
            MLdataList.append(data_batch_formatter(data_batch))
        MLdataList = split_data(MLdataList, NUMBER_OF_DATA_BATCHES+6)
        # Send to each queue
        while True:
            for id in range(len(TOPIC_NAMES)):
                queue_name = TOPIC_NAMES[id]
                
                # Declare queue (ensures it exists)
                channel.queue_declare(queue=queue_name, durable=True,auto_delete=True,
                arguments={"x-expires": 1000})
                
                if not MLdataList:
                    message = "No ML data available"
                else:
                    message = MLdataList[id]
                    
                    
                
                # Send message
                try:
                    t0 = time.perf_counter()
                    message_bytes = pickle.dumps(message)
                    message_compressed = zlib.compress(message_bytes, level=1)
                    t1 = time.perf_counter()
                    COMBINED_LATENCY.observe(t1-t0)
                    confirmed = channel.basic_publish(
                        exchange='',
                        routing_key=queue_name,
                        body=message_compressed,
                        mandatory=True,
                        properties=pika.BasicProperties(
                            delivery_mode=2,  # Make message persistent
                            headers={'msg_sent_at_ms': int(time.time() * 1000)},
                        )
                    )
                    if confirmed:
                        print(f"ACK from broker for {queue_name}")
                    else:
                        print(f"NACK from broker for {queue_name}")
                except (UnroutableError, NackError) as exc:
                    print(f"Publish failed for {queue_name}: {exc}")
                
            time.sleep(2)  # Wait 1 seconds before sending next batch
    
    finally:
        # Always close connection
        connection.close()

def get_queues():
    """Initialize queue names and declare them in RabbitMQ"""
    if not TOPIC_NAMES:
        
        try:
            url = "http://127.0.0.1:15672/api/queues/%2F"  # %2F == vhost "/"
            resp = requests.get(url, auth=("guest", "guest"), timeout=10)
            resp.raise_for_status()

            queue_names = [q["name"] for q in resp.json()]
            for name in queue_names:
                TOPIC_NAMES.append(name)
    
            return len(TOPIC_NAMES)
        except requests.RequestException as exc:
            print(f"Failed to fetch queues from RabbitMQ management API: {exc}")     
    else:
        print("Queues are already fetched.")
    
    print("fetched queues: ", TOPIC_NAMES)

if __name__ == '__main__':
    try:
        start_http_server(METRICS_PORT)
        print(f"Publisher Prometheus metrics available at http://localhost:{METRICS_PORT}/metrics")
    except OSError as e:
        print(f"Metrics server already running on port {METRICS_PORT}")
    send_to_queue("Test message from AMQP producer.")
