#!/usr/bin/env python3
"""
Advanced usage example for ActiveMQ Artemis Python client.

This example demonstrates:
- Request-Reply pattern
- Message correlation
- Error handling and retries
- Multiple consumers
- Message filtering
"""

import asyncio
import json
import logging
import time
import uuid
from artemis_client import create_artemis_client, Message, MessageType, Protocol


class RequestReplyClient:
    """Client that demonstrates request-reply pattern."""
    
    def __init__(self, client):
        self.client = client
        self.pending_requests = {}
        self.logger = logging.getLogger(__name__)
    
    async def send_request(self, request_queue: str, reply_queue: str, 
                          request_data: dict, timeout: int = 30) -> dict:
        """Send a request and wait for reply."""
        
        # Generate correlation ID
        correlation_id = str(uuid.uuid4())
        
        # Create request message
        request_message = Message(
            body=json.dumps(request_data),
            headers={
                "content-type": "application/json",
                "correlation-id": correlation_id,
                "reply-to": reply_queue
            },
            correlation_id=correlation_id,
            reply_to=reply_queue,
            message_type=MessageType.JSON
        )
        
        # Set up reply handler
        reply_received = asyncio.Event()
        reply_data = {}
        
        def reply_handler(message: Message):
            if message.correlation_id == correlation_id:
                try:
                    reply_data['response'] = json.loads(message.body)
                    reply_data['headers'] = message.headers
                    reply_received.set()
                except json.JSONDecodeError:
                    reply_data['response'] = message.body
                    reply_data['headers'] = message.headers
                    reply_received.set()
        
        # Subscribe to reply queue
        await self.client.subscribe(reply_queue, reply_handler)
        
        # Send request
        success = await self.client.send_message(request_queue, request_message)
        if not success:
            raise Exception("Failed to send request")
        
        # Wait for reply with timeout
        try:
            await asyncio.wait_for(reply_received.wait(), timeout=timeout)
            return reply_data['response']
        except asyncio.TimeoutError:
            raise Exception(f"Request timeout after {timeout} seconds")
        finally:
            await self.client.unsubscribe(reply_queue)


class MessageProcessor:
    """Advanced message processor with filtering and error handling."""
    
    def __init__(self, client, queue_name: str):
        self.client = client
        self.queue_name = queue_name
        self.processed_count = 0
        self.error_count = 0
        self.logger = logging.getLogger(__name__)
    
    async def start_processing(self, message_filter=None, max_retries=3):
        """Start processing messages with optional filtering."""
        
        def message_handler(message: Message):
            """Process incoming messages."""
            try:
                # Apply filter if provided
                if message_filter and not message_filter(message):
                    self.logger.debug(f"Message filtered out: {message.body[:50]}...")
                    return
                
                # Process message
                self._process_message(message)
                self.processed_count += 1
                
            except Exception as e:
                self.error_count += 1
                self.logger.error(f"Error processing message: {e}")
                
                # Implement retry logic here if needed
                if self.error_count <= max_retries:
                    self.logger.info(f"Retrying... ({self.error_count}/{max_retries})")
        
        await self.client.subscribe(self.queue_name, message_handler)
        self.logger.info(f"Started processing messages from {self.queue_name}")
    
    def _process_message(self, message: Message):
        """Process a single message."""
        self.logger.info(f"Processing message: {message.body[:100]}...")
        
        # Simulate processing time
        time.sleep(0.1)
        
        # Example processing logic
        if message.message_type == MessageType.JSON:
            try:
                data = json.loads(message.body)
                self.logger.info(f"Processed JSON data: {data}")
            except json.JSONDecodeError:
                self.logger.warning("Invalid JSON in message")
        else:
            self.logger.info(f"Processed text message: {message.body}")
    
    def get_stats(self):
        """Get processing statistics."""
        return {
            "processed": self.processed_count,
            "errors": self.error_count,
            "success_rate": self.processed_count / (self.processed_count + self.error_count) if (self.processed_count + self.error_count) > 0 else 0
        }


async def advanced_example():
    """Advanced usage example."""
    
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    print("ActiveMQ Artemis Python Client - Advanced Example")
    print("=" * 60)
    
    try:
        # Create client
        client = await create_artemis_client(
            host="localhost",
            port=61613,
            username="admin",
            password="admin",
            protocol=Protocol.STOMP
        )
        
        if not client.is_connected:
            print("❌ Failed to connect to ActiveMQ Artemis")
            return
        
        print("✅ Connected to ActiveMQ Artemis")
        
        # Example 1: Request-Reply Pattern
        print("\n🔄 Request-Reply Pattern Example")
        print("-" * 40)
        
        request_reply_client = RequestReplyClient(client)
        
        # Simulate a service that processes requests
        async def service_handler(message: Message):
            """Simulate a service processing requests."""
            try:
                request_data = json.loads(message.body)
                response_data = {
                    "status": "success",
                    "processed_data": request_data,
                    "result": f"Processed: {request_data.get('message', 'unknown')}"
                }
                
                # Send reply
                reply_message = Message(
                    body=json.dumps(response_data),
                    headers={"content-type": "application/json"},
                    correlation_id=message.correlation_id,
                    message_type=MessageType.JSON
                )
                
                await client.send_message(message.reply_to, reply_message)
                print(f"📤 Sent reply for correlation ID: {message.correlation_id}")
                
            except Exception as e:
                print(f"❌ Error processing request: {e}")
        
        # Subscribe service to request queue
        await client.subscribe("service.requests", service_handler)
        
        # Send a request
        request_data = {
            "message": "Hello from client!",
            "timestamp": str(asyncio.get_event_loop().time()),
            "client_id": "python_client"
        }
        
        try:
            response = await request_reply_client.send_request(
                "service.requests", 
                "client.replies", 
                request_data, 
                timeout=10
            )
            print(f"📨 Received response: {response}")
        except Exception as e:
            print(f"❌ Request failed: {e}")
        
        # Example 2: Message Processing with Filtering
        print("\n🔍 Message Processing with Filtering")
        print("-" * 40)
        
        processor = MessageProcessor(client, "filtered.messages")
        
        # Define message filter
        def priority_filter(message: Message):
            """Filter messages by priority."""
            priority = message.headers.get('priority', 'normal')
            return priority in ['high', 'urgent']
        
        # Start processing with filter
        await processor.start_processing(message_filter=priority_filter)
        
        # Send test messages with different priorities
        test_messages = [
            {"body": "Low priority message", "headers": {"priority": "low"}},
            {"body": "High priority message", "headers": {"priority": "high"}},
            {"body": "Normal priority message", "headers": {"priority": "normal"}},
            {"body": "Urgent message", "headers": {"priority": "urgent"}},
        ]
        
        for msg_data in test_messages:
            message = Message(
                body=msg_data["body"],
                headers=msg_data["headers"],
                message_type=MessageType.TEXT
            )
            await client.send_message("filtered.messages", message)
            print(f"📤 Sent: {msg_data['body']} (priority: {msg_data['headers']['priority']})")
        
        # Wait for processing
        await asyncio.sleep(2)
        
        # Show processing stats
        stats = processor.get_stats()
        print(f"📊 Processing stats: {stats}")
        
        # Example 3: Multiple Consumers
        print("\n👥 Multiple Consumers Example")
        print("-" * 40)
        
        consumer_count = 3
        consumers = []
        
        for i in range(consumer_count):
            def create_consumer(consumer_id):
                def consumer_handler(message: Message):
                    print(f"Consumer {consumer_id} processed: {message.body}")
                return consumer_handler
            
            await client.subscribe(f"multi.consumer.queue", create_consumer(i))
            consumers.append(i)
        
        print(f"✅ Started {consumer_count} consumers")
        
        # Send messages to be distributed among consumers
        for i in range(10):
            message = Message(
                body=f"Message for consumer distribution #{i}",
                message_type=MessageType.TEXT
            )
            await client.send_message("multi.consumer.queue", message)
        
        # Wait for processing
        await asyncio.sleep(3)
        
        print("✅ Advanced examples completed")
        
    except Exception as e:
        print(f"❌ Error: {e}")
        
    finally:
        if 'client' in locals():
            print("🔌 Disconnecting...")
            await client.disconnect()
            print("✅ Disconnected")


if __name__ == "__main__":
    asyncio.run(advanced_example())
