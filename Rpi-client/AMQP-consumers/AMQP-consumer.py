import pika
from prometheus_client import start_http_server
from pika_prometheus import InstrumentedBlockingConnection, InstrumentedChannel
import pickle
import random
import os

class SampleListener:

    def __init__(self,prometheus_port=8031):
        self.client_id = random.randint(1, 100000)
        self.location_queue = "test-rabbitmq-queue"+str(self.client_id)
        start_http_server(prometheus_port)
        
        # Create connection parameters to connect Mac RabbitMQ server
        credentials = pika.PlainCredentials('guest', 'guest') # check these!
        parameters = pika.ConnectionParameters(
            host='x.x.x.x', #host ip
            port=5672,
            credentials=credentials
        )
        
        # Establish connection and channel
        self.conn = InstrumentedBlockingConnection(parameters)
        self.channel = self.conn.channel()
        print(os.getpid())
        
        # Declare queue (creates if doesn't exist)
        self.channel.queue_declare(queue=self.location_queue, durable=True,auto_delete=True,arguments={"x-expires": 1000})


    def on_message(self, ch, method, properties, body):
        """Callback function when message is received"""
        dict_obj = pickle.loads(body)
        print(dict_obj)
        # Acknowledge message (optional, remove if using auto_ack=True)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        pickle.dump(dict_obj, open(f'data_batch-{self.client_id}.pkl', 'wb'))

    def receive_from_queue(self):
        instrumented_callback = InstrumentedChannel.instrument_callback(
            self.on_message,
            queue=self.location_queue
        )

        """Start consuming messages from queue"""
        self.channel.basic_consume(
            queue=self.location_queue,
            on_message_callback=self.on_message,
            auto_ack=False  # Set to True for automatic acknowledgment
        )
        
        print(f'Waiting for messages from {self.location_queue}. To exit press CTRL+C')
        
        try:
            self.channel.start_consuming()
        except KeyboardInterrupt:
            print("\nStopping consumer...")
            self.channel.stop_consuming()
            self.conn.close()


if __name__ == '__main__':
    sampleListener = SampleListener()
    sampleListener.receive_from_queue()
