"""
Prometheus instrumentation for Pika AMQP client.

Usage:
    from pika_prometheus import InstrumentedBlockingConnection, InstrumentedChannel
    
    # Use instrumented connection
    connection = InstrumentedBlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    
    # Publishing will be automatically instrumented
    channel.basic_publish(exchange='', routing_key='queue_name', body='message')
    
    # For consuming, wrap your callback
    def callback(ch, method, properties, body):
        # Your message processing logic
        pass
    
    instrumented_callback = InstrumentedChannel.instrument_callback(callback)
    channel.basic_consume(queue='queue_name', on_message_callback=instrumented_callback)
"""

import time
import functools
from typing import Callable, Optional
import pika
from prometheus_client import Counter, Histogram, Gauge


# Metrics for message publishing
published_messages_total = Counter(
    'amqp_published_messages_total',
    'Total number of messages published',
    ['exchange', 'routing_key', 'status']
)

publish_duration_seconds = Histogram(
    'amqp_publish_duration_seconds',
    'Time spent publishing messages',
    ['exchange', 'routing_key']
)

# Metrics for message consuming
consumed_messages_total = Counter(
    'amqp_consumed_messages_total',
    'Total number of messages consumed',
    ['queue', 'status']
)

message_processing_duration_seconds = Histogram(
    'amqp_message_processing_duration_seconds',
    'Time spent processing consumed messages',
    ['queue', 'status']
)

# Metrics for connections and channels
active_connections = Gauge(
    'amqp_active_connections',
    'Number of active AMQP connections'
)

active_channels = Gauge(
    'amqp_active_channels',
    'Number of active AMQP channels'
)

connection_errors_total = Counter(
    'amqp_connection_errors_total',
    'Total number of connection errors',
    ['error_type']
)


class InstrumentedBlockingConnection(pika.BlockingConnection):
    """Instrumented BlockingConnection that tracks connection metrics."""
    
    def __init__(self, *args, **kwargs):
        try:
            super().__init__(*args, **kwargs)
            active_connections.inc()
        except Exception as e:
            connection_errors_total.labels(error_type=type(e).__name__).inc()
            raise
    
    def close(self, *args, **kwargs):
        result = super().close(*args, **kwargs)
        active_connections.dec()
        return result
    
    def channel(self, channel_number=None):
        """Create an instrumented channel."""
        base_channel = super().channel(channel_number)
        return InstrumentedChannel(base_channel)


class InstrumentedChannel:
    """Wrapper around Pika channel that instruments publishing and consuming."""
    
    def __init__(self, channel: pika.channel.Channel):
        self._channel = channel
        active_channels.inc()
    
    def __getattr__(self, name):
        """Delegate all other methods to the underlying channel."""
        return getattr(self._channel, name)
    
    def basic_publish(
        self,
        exchange: str,
        routing_key: str,
        body: bytes,
        properties=None,
        mandatory=False
    ):
        """Instrumented version of basic_publish."""
        start_time = time.time()
        status = 'success'
        
        try:
            result = self._channel.basic_publish(
                exchange=exchange,
                routing_key=routing_key,
                body=body,
                properties=properties,
                mandatory=mandatory
            )
            return result
        except Exception as e:
            status = 'error'
            raise
        finally:
            duration = time.time() - start_time
            published_messages_total.labels(
                exchange=exchange or '(default)',
                routing_key=routing_key,
                status=status
            ).inc()
            publish_duration_seconds.labels(
                exchange=exchange or '(default)',
                routing_key=routing_key
            ).observe(duration)
    
    def basic_consume(
        self,
        queue: str,
        on_message_callback: Callable,
        auto_ack=False,
        exclusive=False,
        consumer_tag=None,
        arguments=None
    ):
        """Instrumented version of basic_consume."""
        # Wrap the callback with instrumentation
        instrumented_callback = self._instrument_callback(on_message_callback, queue)
        
        return self._channel.basic_consume(
            queue=queue,
            on_message_callback=instrumented_callback,
            auto_ack=auto_ack,
            exclusive=exclusive,
            consumer_tag=consumer_tag,
            arguments=arguments
        )
    
    @staticmethod
    def _instrument_callback(callback: Callable, queue: str) -> Callable:
        """Wrap a message callback with Prometheus instrumentation."""
        @functools.wraps(callback)
        def instrumented_callback(ch, method, properties, body):
            start_time = time.time()
            status = 'success'
            
            try:
                result = callback(ch, method, properties, body)
                return result
            except Exception as e:
                status = 'error'
                raise
            finally:
                duration = time.time() - start_time
                consumed_messages_total.labels(
                    queue=queue,
                    status=status
                ).inc()
                message_processing_duration_seconds.labels(
                    queue=queue,
                    status=status
                ).observe(duration)
        
        return instrumented_callback
    
    @staticmethod
    def instrument_callback(callback: Callable, queue: str = 'unknown') -> Callable:
        """
        Public method to manually instrument a callback.
        Useful when you can't use the instrumented channel directly.
        """
        return InstrumentedChannel._instrument_callback(callback, queue)
    
    def close(self):
        """Close the channel and decrement the active channels gauge."""
        result = self._channel.close()
        active_channels.dec()
        return result


class InstrumentedSelectConnection(pika.SelectConnection):
    """Instrumented SelectConnection for async usage."""
    
    def __init__(self, *args, **kwargs):
        try:
            super().__init__(*args, **kwargs)
            active_connections.inc()
        except Exception as e:
            connection_errors_total.labels(error_type=type(e).__name__).inc()
            raise
    
    def close(self, *args, **kwargs):
        result = super().close(*args, **kwargs)
        active_connections.dec()
        return result


# Convenience function for creating instrumented callbacks
def instrument_consumer(queue: str = 'unknown'):
    """
    Decorator to instrument a message consumer callback.
    
    Usage:
        @instrument_consumer(queue='my_queue')
        def my_callback(ch, method, properties, body):
            # Process message
            pass
    """
    def decorator(callback: Callable) -> Callable:
        return InstrumentedChannel.instrument_callback(callback, queue)
    return decorator