# ActiveMQ Artemis Python Client

A comprehensive Python client for Apache ActiveMQ Artemis message broker. This client supports both AMQP and STOMP protocols with async and sync operations.

## Features

- 🚀 **Multi-Protocol Support**: AMQP and STOMP protocols
- 🔄 **Async/Sync Operations**: Full async support with asyncio
- 📨 **Message Types**: Text, JSON, and Binary message support
- 🔗 **Connection Management**: Automatic reconnection and heartbeat support
- 🎯 **Request-Reply Pattern**: Built-in support for request-reply messaging
- 🔍 **Message Filtering**: Advanced message filtering capabilities
- 📊 **Error Handling**: Comprehensive error handling and retry logic
- 🏗️ **Extensible**: Easy to extend and customize

## Installation

1. Clone this repository:
```bash
git clone <repository-url>
cd mbus-client
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

## Quick Start

### Basic Usage

```python
import asyncio
from artemis_client import create_artemis_client, Message, MessageType, Protocol

async def main():
    # Create client
    client = await create_artemis_client(
        host="localhost",
        port=61613,  # STOMP port
        username="admin",
        password="admin",
        protocol=Protocol.STOMP
    )
    
    # Message handler
    def message_handler(message: Message):
        print(f"Received: {message.body}")
    
    # Subscribe to a queue
    await client.subscribe("test.queue", message_handler)
    
    # Send a message
    message = Message(
        body="Hello ActiveMQ Artemis!",
        headers={"type": "greeting"},
        message_type=MessageType.TEXT
    )
    
    await client.send_message("test.queue", message)
    
    # Clean up
    await client.disconnect()

# Run the example
asyncio.run(main())
```

### AMQP Example

```python
import asyncio
from artemis_client import create_artemis_client, Message, MessageType, Protocol

async def amqp_example():
    # Create AMQP client
    client = await create_artemis_client(
        host="localhost",
        port=5672,  # AMQP port
        username="admin",
        password="admin",
        protocol=Protocol.AMQP
    )
    
    # Send JSON message
    json_message = Message(
        body='{"greeting": "Hello from AMQP!"}',
        headers={"content-type": "application/json"},
        message_type=MessageType.JSON
    )
    
    await client.send_message("test.amqp.queue", json_message)
    await client.disconnect()

asyncio.run(amqp_example())
```

## Configuration

### Connection Configuration

```python
from artemis_client import ConnectionConfig, Protocol

config = ConnectionConfig(
    host="localhost",
    port=5672,  # AMQP: 5672, STOMP: 61613
    username="admin",
    password="admin",
    virtual_host="/",
    protocol=Protocol.AMQP,  # or Protocol.STOMP
    ssl=False,
    heartbeat=60,
    connection_timeout=30
)
```

### Message Configuration

```python
from artemis_client import Message, MessageType

# Text message
text_message = Message(
    body="Hello World",
    headers={"type": "greeting"},
    message_type=MessageType.TEXT
)

# JSON message
json_message = Message(
    body='{"data": "value", "number": 42}',
    headers={"content-type": "application/json"},
    message_type=MessageType.JSON
)

# Message with correlation
correlated_message = Message(
    body="Request data",
    message_id="msg-123",
    correlation_id="corr-456",
    reply_to="reply.queue"
)
```

## Advanced Features

### Request-Reply Pattern

```python
from artemis_client import RequestReplyClient

# Create request-reply client
request_client = RequestReplyClient(client)

# Send request and wait for reply
response = await request_client.send_request(
    request_queue="service.requests",
    reply_queue="client.replies",
    request_data={"action": "process", "data": "value"},
    timeout=30
)
```

### Message Filtering

```python
def priority_filter(message: Message):
    """Filter messages by priority."""
    priority = message.headers.get('priority', 'normal')
    return priority in ['high', 'urgent']

# Start processing with filter
processor = MessageProcessor(client, "filtered.queue")
await processor.start_processing(message_filter=priority_filter)
```

### Multiple Consumers

```python
# Create multiple consumers for load balancing
for i in range(3):
    def create_consumer(consumer_id):
        def consumer_handler(message: Message):
            print(f"Consumer {consumer_id}: {message.body}")
        return consumer_handler
    
    await client.subscribe("work.queue", create_consumer(i))
```

## Examples

The repository includes comprehensive examples:

- **Basic Usage** (`examples/basic_usage.py`): Simple send/receive operations
- **Advanced Usage** (`examples/advanced_usage.py`): Request-reply, filtering, multiple consumers

Run examples:

```bash
# Basic example
python examples/basic_usage.py

# Advanced example
python examples/advanced_usage.py
```

## Protocol Support

### AMQP (Advanced Message Queuing Protocol)
- Port: 5672 (default)
- Features: High performance, reliable delivery, advanced routing
- Best for: Enterprise applications, high-throughput scenarios

### STOMP (Simple Text Oriented Messaging Protocol)
- Port: 61613 (default)
- Features: Simple, text-based protocol, easy debugging
- Best for: Web applications, simple integrations

## Error Handling

The client includes comprehensive error handling:

```python
try:
    client = await create_artemis_client(...)
    await client.send_message("queue", message)
except ConnectionError as e:
    print(f"Connection failed: {e}")
except Exception as e:
    print(f"Unexpected error: {e}")
finally:
    if client.is_connected:
        await client.disconnect()
```

## Logging

Configure logging for debugging:

```python
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
```

## Requirements

- Python 3.7+
- pika>=1.3.0 (for AMQP)
- stomp.py>=8.0.0 (for STOMP)
- pydantic>=2.0.0 (for data validation)

## ActiveMQ Artemis Setup

### Docker Setup

```bash
# Run ActiveMQ Artemis with Docker
docker run -it --rm -p 61613:61613 -p 5672:5672 -p 8161:8161 \
  -e ARTEMIS_USERNAME=admin \
  -e ARTEMIS_PASSWORD=admin \
  apache/activemq-artemis:latest
```

### Manual Setup

1. Download ActiveMQ Artemis from [Apache ActiveMQ Artemis](https://activemq.apache.org/components/artemis/)
2. Extract and run:
```bash
./bin/artemis create mybroker
./bin/artemis run
```

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## License

This project is licensed under the Apache License 2.0 - see the LICENSE file for details.

## Support

For issues and questions:
- Check the examples in the `examples/` directory
- Review the ActiveMQ Artemis documentation
- Open an issue in this repository

## References

- [Apache ActiveMQ Artemis](https://activemq.apache.org/components/artemis/)
- [AMQP Protocol](https://www.amqp.org/)
- [STOMP Protocol](https://stomp.github.io/)
