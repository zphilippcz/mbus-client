#!/usr/bin/env python3
"""
Basic usage example for ActiveMQ Artemis Python client.

This example demonstrates:
- Connecting to ActiveMQ Artemis
- Sending messages
- Receiving messages
- Basic error handling
"""

import asyncio
import logging
from artemis_client import create_artemis_client, Message, MessageType, Protocol


async def basic_example():
    """Basic example of using the ActiveMQ Artemis client."""
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    print("ActiveMQ Artemis Python Client - Basic Example")
    print("=" * 50)
    
    try:
        # Create client with STOMP protocol
        client = await create_artemis_client(
            host="localhost",
            port=61613,  # STOMP port
            username="admin",
            password="admin",
            protocol=Protocol.STOMP
        )
        
        if not client.is_connected:
            print("❌ Failed to connect to ActiveMQ Artemis")
            return
        
        print("✅ Connected to ActiveMQ Artemis")
        
        # Message counter
        message_count = 0
        
        def message_handler(message: Message):
            """Handle incoming messages."""
            nonlocal message_count
            message_count += 1
            print(f"📨 Received message #{message_count}:")
            print(f"   Body: {message.body}")
            print(f"   Headers: {message.headers}")
            print(f"   Message ID: {message.message_id}")
            print()
        
        # Subscribe to a test queue
        queue_name = "test.basic.queue"
        print(f"📡 Subscribing to queue: {queue_name}")
        await client.subscribe(queue_name, message_handler)
        
        # Send some test messages
        print("📤 Sending test messages...")
        
        for i in range(5):
            message = Message(
                body=f"Hello ActiveMQ Artemis! Message #{i+1}",
                headers={
                    "message_number": i+1,
                    "sender": "python_client",
                    "timestamp": str(asyncio.get_event_loop().time())
                },
                message_type=MessageType.TEXT
            )
            
            success = await client.send_message(queue_name, message)
            if success:
                print(f"   ✅ Sent message #{i+1}")
            else:
                print(f"   ❌ Failed to send message #{i+1}")
            
            # Small delay between messages
            await asyncio.sleep(0.5)
        
        # Wait for messages to be processed
        print("⏳ Waiting for messages to be processed...")
        await asyncio.sleep(3)
        
        print(f"📊 Total messages received: {message_count}")
        
    except Exception as e:
        print(f"❌ Error: {e}")
        
    finally:
        # Clean up
        if 'client' in locals():
            print("🔌 Disconnecting...")
            await client.disconnect()
            print("✅ Disconnected")


async def amqp_example():
    """Example using AMQP protocol."""
    
    print("\n" + "=" * 50)
    print("ActiveMQ Artemis Python Client - AMQP Example")
    print("=" * 50)
    
    try:
        # Create client with AMQP protocol
        client = await create_artemis_client(
            host="localhost",
            port=5672,  # AMQP port
            username="admin",
            password="admin",
            protocol=Protocol.AMQP
        )
        
        if not client.is_connected:
            print("❌ Failed to connect to ActiveMQ Artemis via AMQP")
            return
        
        print("✅ Connected to ActiveMQ Artemis via AMQP")
        
        # Send a JSON message
        json_message = Message(
            body='{"greeting": "Hello from AMQP!", "timestamp": "' + str(asyncio.get_event_loop().time()) + '"}',
            headers={"content-type": "application/json"},
            message_type=MessageType.JSON
        )
        
        success = await client.send_message("test.amqp.queue", json_message)
        if success:
            print("✅ JSON message sent via AMQP")
        else:
            print("❌ Failed to send JSON message")
        
    except Exception as e:
        print(f"❌ AMQP Error: {e}")
        
    finally:
        if 'client' in locals():
            await client.disconnect()


if __name__ == "__main__":
    # Run examples
    asyncio.run(basic_example())
    asyncio.run(amqp_example())
