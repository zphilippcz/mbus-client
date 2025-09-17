#!/usr/bin/env python3
"""
Command-line interface for ActiveMQ Artemis Python Client
"""

import argparse
import asyncio
import json
import logging
import sys
from artemis_client import create_artemis_client, Message, MessageType, Protocol


def setup_logging(verbose: bool = False):
    """Setup logging configuration."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )


async def send_message(args):
    """Send a message to a queue."""
    client = await create_artemis_client(
        host=args.host,
        port=args.port,
        username=args.username,
        password=args.password,
        protocol=Protocol.STOMP if args.protocol == 'stomp' else Protocol.AMQP
    )
    
    if not client.is_connected:
        print("❌ Failed to connect to ActiveMQ Artemis")
        return 1
    
    # Create message
    message_type = MessageType.JSON if args.json else MessageType.TEXT
    message = Message(
        body=args.message,
        headers=json.loads(args.headers) if args.headers else {},
        message_type=message_type
    )
    
    # Send message
    success = await client.send_message(args.queue, message)
    
    if success:
        print(f"✅ Message sent to {args.queue}")
    else:
        print(f"❌ Failed to send message to {args.queue}")
        return 1
    
    await client.disconnect()
    return 0


async def receive_messages(args):
    """Receive messages from a queue."""
    client = await create_artemis_client(
        host=args.host,
        port=args.port,
        username=args.username,
        password=args.password,
        protocol=Protocol.STOMP if args.protocol == 'stomp' else Protocol.AMQP
    )
    
    if not client.is_connected:
        print("❌ Failed to connect to ActiveMQ Artemis")
        return 1
    
    message_count = 0
    
    def message_handler(message: Message):
        nonlocal message_count
        message_count += 1
        
        print(f"\n📨 Message #{message_count}")
        print(f"   Queue: {args.queue}")
        print(f"   Body: {message.body}")
        print(f"   Headers: {message.headers}")
        if message.message_id:
            print(f"   Message ID: {message.message_id}")
        if message.correlation_id:
            print(f"   Correlation ID: {message.correlation_id}")
        print("-" * 50)
    
    # Subscribe to queue
    await client.subscribe(args.queue, message_handler)
    print(f"📡 Listening for messages on {args.queue}...")
    print("Press Ctrl+C to stop")
    
    try:
        # Keep running until interrupted
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        print(f"\n📊 Received {message_count} messages")
    
    await client.disconnect()
    return 0


async def test_connection(args):
    """Test connection to ActiveMQ Artemis."""
    client = await create_artemis_client(
        host=args.host,
        port=args.port,
        username=args.username,
        password=args.password,
        protocol=Protocol.STOMP if args.protocol == 'stomp' else Protocol.AMQP
    )
    
    if client.is_connected:
        print("✅ Successfully connected to ActiveMQ Artemis")
        await client.disconnect()
        return 0
    else:
        print("❌ Failed to connect to ActiveMQ Artemis")
        return 1


def main():
    """Main CLI function."""
    parser = argparse.ArgumentParser(
        description="ActiveMQ Artemis Python Client CLI",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Test connection
  python cli.py test --host localhost --port 61613 --protocol stomp
  
  # Send a message
  python cli.py send --queue test.queue --message "Hello World"
  
  # Send JSON message
  python cli.py send --queue test.queue --message '{"key": "value"}' --json
  
  # Receive messages
  python cli.py receive --queue test.queue
        """
    )
    
    # Global arguments
    parser.add_argument('--host', default='localhost', help='ActiveMQ Artemis host')
    parser.add_argument('--port', type=int, default=61613, help='ActiveMQ Artemis port')
    parser.add_argument('--username', default='admin', help='Username')
    parser.add_argument('--password', default='admin', help='Password')
    parser.add_argument('--protocol', choices=['amqp', 'stomp'], default='stomp', help='Protocol to use')
    parser.add_argument('--verbose', '-v', action='store_true', help='Verbose output')
    
    # Subcommands
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Test command
    test_parser = subparsers.add_parser('test', help='Test connection')
    
    # Send command
    send_parser = subparsers.add_parser('send', help='Send a message')
    send_parser.add_argument('--queue', required=True, help='Queue name')
    send_parser.add_argument('--message', required=True, help='Message body')
    send_parser.add_argument('--json', action='store_true', help='Send as JSON message')
    send_parser.add_argument('--headers', help='Message headers as JSON string')
    
    # Receive command
    receive_parser = subparsers.add_parser('receive', help='Receive messages')
    receive_parser.add_argument('--queue', required=True, help='Queue name')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return 1
    
    # Setup logging
    setup_logging(args.verbose)
    
    # Execute command
    if args.command == 'test':
        return asyncio.run(test_connection(args))
    elif args.command == 'send':
        return asyncio.run(send_message(args))
    elif args.command == 'receive':
        return asyncio.run(receive_messages(args))
    else:
        parser.print_help()
        return 1


if __name__ == '__main__':
    sys.exit(main())
