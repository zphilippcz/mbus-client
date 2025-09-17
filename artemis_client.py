"""
ActiveMQ Artemis Python Client

A comprehensive Python client for Apache ActiveMQ Artemis message broker.
Supports both AMQP and STOMP protocols with async and sync operations.
"""

import asyncio
import json
import logging
import threading
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Union

import pika
import stomp
from pydantic import BaseModel, Field


class MessageType(Enum):
    """Message types supported by the client."""
    TEXT = "text"
    JSON = "json"
    BINARY = "binary"


class Protocol(Enum):
    """Supported protocols."""
    AMQP = "amqp"
    STOMP = "stomp"


@dataclass
class ConnectionConfig:
    """Connection configuration for ActiveMQ Artemis."""
    host: str = "localhost"
    port: int = 5672  # AMQP default port
    username: str = "admin"
    password: str = "admin"
    virtual_host: str = "/"
    protocol: Protocol = Protocol.AMQP
    ssl: bool = False
    heartbeat: int = 60
    connection_timeout: int = 30


class Message(BaseModel):
    """Message model for ActiveMQ Artemis."""
    body: str = Field(..., description="Message body")
    headers: Dict[str, Any] = Field(default_factory=dict, description="Message headers")
    properties: Dict[str, Any] = Field(default_factory=dict, description="Message properties")
    message_id: Optional[str] = None
    correlation_id: Optional[str] = None
    reply_to: Optional[str] = None
    timestamp: Optional[int] = None
    message_type: MessageType = MessageType.TEXT


class ArtemisClient(ABC):
    """Abstract base class for ActiveMQ Artemis clients."""
    
    def __init__(self, config: ConnectionConfig):
        self.config = config
        self.logger = logging.getLogger(__name__)
        self._connected = False
        self._connection = None
        
    @abstractmethod
    async def connect(self) -> bool:
        """Connect to ActiveMQ Artemis broker."""
        pass
    
    @abstractmethod
    async def disconnect(self) -> bool:
        """Disconnect from ActiveMQ Artemis broker."""
        pass
    
    @abstractmethod
    async def send_message(self, destination: str, message: Message) -> bool:
        """Send a message to a destination."""
        pass
    
    @abstractmethod
    async def subscribe(self, destination: str, callback: Callable[[Message], None]) -> bool:
        """Subscribe to a destination."""
        pass
    
    @abstractmethod
    async def unsubscribe(self, destination: str) -> bool:
        """Unsubscribe from a destination."""
        pass
    
    @property
    def is_connected(self) -> bool:
        """Check if client is connected."""
        return self._connected


class AMQPArtemisClient(ArtemisClient):
    """ActiveMQ Artemis client using AMQP protocol."""
    
    def __init__(self, config: ConnectionConfig):
        super().__init__(config)
        self._channel = None
        self._consumers = {}
        
    async def connect(self) -> bool:
        """Connect to ActiveMQ Artemis using AMQP."""
        try:
            credentials = pika.PlainCredentials(
                self.config.username, 
                self.config.password
            )
            
            connection_params = pika.ConnectionParameters(
                host=self.config.host,
                port=self.config.port,
                virtual_host=self.config.virtual_host,
                credentials=credentials,
                heartbeat=self.config.heartbeat,
                connection_attempts=3,
                retry_delay=2
            )
            
            self._connection = pika.BlockingConnection(connection_params)
            self._channel = self._connection.channel()
            self._connected = True
            
            self.logger.info("Connected to ActiveMQ Artemis via AMQP")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect to ActiveMQ Artemis: {e}")
            return False
    
    async def disconnect(self) -> bool:
        """Disconnect from ActiveMQ Artemis."""
        try:
            if self._connection and not self._connection.is_closed:
                self._connection.close()
            self._connected = False
            self.logger.info("Disconnected from ActiveMQ Artemis")
            return True
        except Exception as e:
            self.logger.error(f"Error disconnecting: {e}")
            return False
    
    async def send_message(self, destination: str, message: Message) -> bool:
        """Send a message to a destination."""
        try:
            if not self._connected or not self._channel:
                raise Exception("Not connected to broker")
            
            # Prepare message properties
            properties = pika.BasicProperties(
                message_id=message.message_id,
                correlation_id=message.correlation_id,
                reply_to=message.reply_to,
                timestamp=message.timestamp or int(time.time()),
                headers=message.headers,
                **message.properties
            )
            
            # Send message
            self._channel.basic_publish(
                exchange='',
                routing_key=destination,
                body=message.body,
                properties=properties
            )
            
            self.logger.debug(f"Message sent to {destination}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to send message: {e}")
            return False
    
    async def subscribe(self, destination: str, callback: Callable[[Message], None]) -> bool:
        """Subscribe to a destination."""
        try:
            if not self._connected or not self._channel:
                raise Exception("Not connected to broker")
            
            # Declare queue
            self._channel.queue_declare(queue=destination, durable=True)
            
            def message_handler(ch, method, properties, body):
                """Handle incoming messages."""
                try:
                    # Convert pika message to our Message model
                    artemis_message = Message(
                        body=body.decode('utf-8'),
                        headers=properties.headers or {},
                        properties={
                            'message_id': properties.message_id,
                            'correlation_id': properties.correlation_id,
                            'reply_to': properties.reply_to,
                            'timestamp': properties.timestamp
                        },
                        message_id=properties.message_id,
                        correlation_id=properties.correlation_id,
                        reply_to=properties.reply_to,
                        timestamp=properties.timestamp
                    )
                    
                    callback(artemis_message)
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    
                except Exception as e:
                    self.logger.error(f"Error processing message: {e}")
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            
            # Start consuming
            self._channel.basic_consume(
                queue=destination,
                on_message_callback=message_handler
            )
            
            self._consumers[destination] = callback
            self.logger.info(f"Subscribed to {destination}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to subscribe to {destination}: {e}")
            return False
    
    async def unsubscribe(self, destination: str) -> bool:
        """Unsubscribe from a destination."""
        try:
            if destination in self._consumers:
                self._channel.basic_cancel(consumer_tag=destination)
                del self._consumers[destination]
                self.logger.info(f"Unsubscribed from {destination}")
                return True
            return False
        except Exception as e:
            self.logger.error(f"Failed to unsubscribe from {destination}: {e}")
            return False


class STOMPArtemisClient(ArtemisClient):
    """ActiveMQ Artemis client using STOMP protocol."""
    
    def __init__(self, config: ConnectionConfig):
        super().__init__(config)
        self._stomp_connection = None
        self._consumers = {}
        self._listener = None
        
    async def connect(self) -> bool:
        """Connect to ActiveMQ Artemis using STOMP."""
        try:
            # Create STOMP connection
            self._stomp_connection = stomp.Connection(
                [(self.config.host, self.config.port)],
                heartbeats=(self.config.heartbeat * 1000, self.config.heartbeat * 1000)
            )
            
            # Set up listener
            self._listener = STOMPListener(self)
            self._stomp_connection.set_listener('', self._listener)
            
            # Connect
            self._stomp_connection.connect(
                username=self.config.username,
                password=self.config.password,
                wait=True
            )
            
            self._connected = True
            self.logger.info("Connected to ActiveMQ Artemis via STOMP")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect to ActiveMQ Artemis: {e}")
            return False
    
    async def disconnect(self) -> bool:
        """Disconnect from ActiveMQ Artemis."""
        try:
            if self._stomp_connection and self._stomp_connection.is_connected():
                self._stomp_connection.disconnect()
            self._connected = False
            self.logger.info("Disconnected from ActiveMQ Artemis")
            return True
        except Exception as e:
            self.logger.error(f"Error disconnecting: {e}")
            return False
    
    async def send_message(self, destination: str, message: Message) -> bool:
        """Send a message to a destination."""
        try:
            if not self._connected or not self._stomp_connection:
                raise Exception("Not connected to broker")
            
            # Prepare headers
            headers = {
                'destination': destination,
                'content-type': 'text/plain',
                **message.headers
            }
            
            if message.message_id:
                headers['message-id'] = message.message_id
            if message.correlation_id:
                headers['correlation-id'] = message.correlation_id
            if message.reply_to:
                headers['reply-to'] = message.reply_to
            
            # Send message
            self._stomp_connection.send(
                destination=destination,
                body=message.body,
                headers=headers
            )
            
            self.logger.debug(f"Message sent to {destination}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to send message: {e}")
            return False
    
    async def subscribe(self, destination: str, callback: Callable[[Message], None]) -> bool:
        """Subscribe to a destination."""
        try:
            if not self._connected or not self._stomp_connection:
                raise Exception("Not connected to broker")
            
            # Subscribe to destination
            self._stomp_connection.subscribe(
                destination=destination,
                id=destination,
                ack='auto'
            )
            
            self._consumers[destination] = callback
            self.logger.info(f"Subscribed to {destination}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to subscribe to {destination}: {e}")
            return False
    
    async def unsubscribe(self, destination: str) -> bool:
        """Unsubscribe from a destination."""
        try:
            if destination in self._consumers:
                self._stomp_connection.unsubscribe(destination=destination, id=destination)
                del self._consumers[destination]
                self.logger.info(f"Unsubscribed from {destination}")
                return True
            return False
        except Exception as e:
            self.logger.error(f"Failed to unsubscribe from {destination}: {e}")
            return False


class STOMPListener(stomp.ConnectionListener):
    """STOMP connection listener."""
    
    def __init__(self, client: STOMPArtemisClient):
        self.client = client
        self.logger = logging.getLogger(__name__)
    
    def on_message(self, headers, body):
        """Handle incoming STOMP messages."""
        try:
            destination = headers.get('destination', '')
            if destination in self.client._consumers:
                # Convert STOMP message to our Message model
                artemis_message = Message(
                    body=body,
                    headers=headers,
                    message_id=headers.get('message-id'),
                    correlation_id=headers.get('correlation-id'),
                    reply_to=headers.get('reply-to'),
                    timestamp=int(time.time())
                )
                
                self.client._consumers[destination](artemis_message)
                
        except Exception as e:
            self.logger.error(f"Error processing STOMP message: {e}")
    
    def on_error(self, headers, body):
        """Handle STOMP errors."""
        self.logger.error(f"STOMP error: {headers} - {body}")
    
    def on_disconnected(self):
        """Handle disconnection."""
        self.client._connected = False
        self.logger.warning("STOMP connection lost")


class ArtemisClientFactory:
    """Factory for creating ActiveMQ Artemis clients."""
    
    @staticmethod
    def create_client(config: ConnectionConfig) -> ArtemisClient:
        """Create a client based on the specified protocol."""
        if config.protocol == Protocol.AMQP:
            return AMQPArtemisClient(config)
        elif config.protocol == Protocol.STOMP:
            return STOMPArtemisClient(config)
        else:
            raise ValueError(f"Unsupported protocol: {config.protocol}")


# Convenience functions
async def create_artemis_client(
    host: str = "localhost",
    port: int = 5672,
    username: str = "admin",
    password: str = "admin",
    protocol: Protocol = Protocol.AMQP,
    **kwargs
) -> ArtemisClient:
    """Create and return an ActiveMQ Artemis client."""
    config = ConnectionConfig(
        host=host,
        port=port,
        username=username,
        password=password,
        protocol=protocol,
        **kwargs
    )
    
    client = ArtemisClientFactory.create_client(config)
    await client.connect()
    return client


# Example usage
if __name__ == "__main__":
    # Configure logging
    logging.basicConfig(level=logging.INFO)
    
    async def example_usage():
        """Example usage of the ActiveMQ Artemis client."""
        # Create client
        client = await create_artemis_client(
            host="localhost",
            port=61613,  # STOMP port
            protocol=Protocol.STOMP
        )
        
        if not client.is_connected:
            print("Failed to connect to ActiveMQ Artemis")
            return
        
        # Message handler
        def message_handler(message: Message):
            print(f"Received message: {message.body}")
            print(f"Headers: {message.headers}")
        
        # Subscribe to a queue
        await client.subscribe("test.queue", message_handler)
        
        # Send a message
        test_message = Message(
            body="Hello ActiveMQ Artemis!",
            headers={"type": "test"},
            message_type=MessageType.TEXT
        )
        
        await client.send_message("test.queue", test_message)
        
        # Keep the connection alive for a while
        await asyncio.sleep(5)
        
        # Clean up
        await client.disconnect()
    
    # Run example
    asyncio.run(example_usage())
