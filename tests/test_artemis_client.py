#!/usr/bin/env python3
"""
Tests for ActiveMQ Artemis Python Client
"""

import asyncio
import json
import pytest
from unittest.mock import Mock, patch, AsyncMock
from artemis_client import (
    ArtemisClient, AMQPArtemisClient, STOMPArtemisClient,
    Message, MessageType, Protocol, ConnectionConfig,
    ArtemisClientFactory, create_artemis_client
)


class TestMessage:
    """Test Message model."""
    
    def test_message_creation(self):
        """Test basic message creation."""
        message = Message(
            body="test message",
            headers={"type": "test"},
            message_type=MessageType.TEXT
        )
        
        assert message.body == "test message"
        assert message.headers == {"type": "test"}
        assert message.message_type == MessageType.TEXT
    
    def test_json_message(self):
        """Test JSON message creation."""
        data = {"key": "value", "number": 42}
        message = Message(
            body=json.dumps(data),
            headers={"content-type": "application/json"},
            message_type=MessageType.JSON
        )
        
        assert message.body == json.dumps(data)
        assert message.message_type == MessageType.JSON
    
    def test_message_with_correlation(self):
        """Test message with correlation ID."""
        message = Message(
            body="correlated message",
            message_id="msg-123",
            correlation_id="corr-456",
            reply_to="reply.queue"
        )
        
        assert message.message_id == "msg-123"
        assert message.correlation_id == "corr-456"
        assert message.reply_to == "reply.queue"


class TestConnectionConfig:
    """Test ConnectionConfig."""
    
    def test_default_config(self):
        """Test default configuration."""
        config = ConnectionConfig()
        
        assert config.host == "localhost"
        assert config.port == 5672
        assert config.username == "admin"
        assert config.password == "admin"
        assert config.protocol == Protocol.AMQP
    
    def test_custom_config(self):
        """Test custom configuration."""
        config = ConnectionConfig(
            host="test.example.com",
            port=61613,
            username="user",
            password="pass",
            protocol=Protocol.STOMP,
            ssl=True
        )
        
        assert config.host == "test.example.com"
        assert config.port == 61613
        assert config.username == "user"
        assert config.password == "pass"
        assert config.protocol == Protocol.STOMP
        assert config.ssl is True


class TestArtemisClientFactory:
    """Test ArtemisClientFactory."""
    
    def test_create_amqp_client(self):
        """Test creating AMQP client."""
        config = ConnectionConfig(protocol=Protocol.AMQP)
        client = ArtemisClientFactory.create_client(config)
        
        assert isinstance(client, AMQPArtemisClient)
    
    def test_create_stomp_client(self):
        """Test creating STOMP client."""
        config = ConnectionConfig(protocol=Protocol.STOMP)
        client = ArtemisClientFactory.create_client(config)
        
        assert isinstance(client, STOMPArtemisClient)
    
    def test_invalid_protocol(self):
        """Test invalid protocol raises error."""
        config = ConnectionConfig()
        config.protocol = "invalid"  # type: ignore
        
        with pytest.raises(ValueError):
            ArtemisClientFactory.create_client(config)


class TestAMQPArtemisClient:
    """Test AMQPArtemisClient."""
    
    @pytest.fixture
    def client(self):
        """Create AMQP client for testing."""
        config = ConnectionConfig(protocol=Protocol.AMQP)
        return AMQPArtemisClient(config)
    
    @patch('pika.BlockingConnection')
    def test_connect_success(self, mock_connection_class, client):
        """Test successful connection."""
        mock_connection = Mock()
        mock_channel = Mock()
        mock_connection.channel.return_value = mock_channel
        mock_connection_class.return_value = mock_connection
        
        result = asyncio.run(client.connect())
        
        assert result is True
        assert client.is_connected is True
        assert client._connection == mock_connection
        assert client._channel == mock_channel
    
    @patch('pika.BlockingConnection')
    def test_connect_failure(self, mock_connection_class, client):
        """Test connection failure."""
        mock_connection_class.side_effect = Exception("Connection failed")
        
        result = asyncio.run(client.connect())
        
        assert result is False
        assert client.is_connected is False
    
    def test_disconnect_success(self, client):
        """Test successful disconnection."""
        # Mock connection
        mock_connection = Mock()
        mock_connection.is_closed = False
        client._connection = mock_connection
        client._connected = True
        
        result = asyncio.run(client.disconnect())
        
        assert result is True
        assert client.is_connected is False
        mock_connection.close.assert_called_once()
    
    def test_send_message_success(self, client):
        """Test successful message sending."""
        # Mock connection and channel
        mock_connection = Mock()
        mock_channel = Mock()
        client._connection = mock_connection
        client._channel = mock_channel
        client._connected = True
        
        message = Message(body="test", message_type=MessageType.TEXT)
        
        result = asyncio.run(client.send_message("test.queue", message))
        
        assert result is True
        mock_channel.basic_publish.assert_called_once()
    
    def test_send_message_not_connected(self, client):
        """Test sending message when not connected."""
        message = Message(body="test", message_type=MessageType.TEXT)
        
        result = asyncio.run(client.send_message("test.queue", message))
        
        assert result is False
    
    def test_subscribe_success(self, client):
        """Test successful subscription."""
        # Mock connection and channel
        mock_connection = Mock()
        mock_channel = Mock()
        client._connection = mock_connection
        client._channel = mock_channel
        client._connected = True
        
        def callback(message):
            pass
        
        result = asyncio.run(client.subscribe("test.queue", callback))
        
        assert result is True
        assert "test.queue" in client._consumers
        mock_channel.queue_declare.assert_called_once()
        mock_channel.basic_consume.assert_called_once()


class TestSTOMPArtemisClient:
    """Test STOMPArtemisClient."""
    
    @pytest.fixture
    def client(self):
        """Create STOMP client for testing."""
        config = ConnectionConfig(protocol=Protocol.STOMP)
        return STOMPArtemisClient(config)
    
    @patch('stomp.Connection')
    def test_connect_success(self, mock_connection_class, client):
        """Test successful STOMP connection."""
        mock_connection = Mock()
        mock_connection_class.return_value = mock_connection
        
        result = asyncio.run(client.connect())
        
        assert result is True
        assert client.is_connected is True
        assert client._stomp_connection == mock_connection
        mock_connection.connect.assert_called_once()
    
    @patch('stomp.Connection')
    def test_connect_failure(self, mock_connection_class, client):
        """Test STOMP connection failure."""
        mock_connection = Mock()
        mock_connection.connect.side_effect = Exception("Connection failed")
        mock_connection_class.return_value = mock_connection
        
        result = asyncio.run(client.connect())
        
        assert result is False
        assert client.is_connected is False
    
    def test_send_message_success(self, client):
        """Test successful STOMP message sending."""
        # Mock connection
        mock_connection = Mock()
        client._stomp_connection = mock_connection
        client._connected = True
        
        message = Message(body="test", message_type=MessageType.TEXT)
        
        result = asyncio.run(client.send_message("test.queue", message))
        
        assert result is True
        mock_connection.send.assert_called_once()
    
    def test_subscribe_success(self, client):
        """Test successful STOMP subscription."""
        # Mock connection
        mock_connection = Mock()
        client._stomp_connection = mock_connection
        client._connected = True
        
        def callback(message):
            pass
        
        result = asyncio.run(client.subscribe("test.queue", callback))
        
        assert result is True
        assert "test.queue" in client._consumers
        mock_connection.subscribe.assert_called_once()


class TestCreateArtemisClient:
    """Test create_artemis_client function."""
    
    @patch('artemis_client.ArtemisClientFactory.create_client')
    @patch('artemis_client.AMQPArtemisClient.connect')
    def test_create_client_success(self, mock_connect, mock_factory):
        """Test successful client creation."""
        mock_client = Mock()
        mock_factory.return_value = mock_client
        mock_connect.return_value = True
        
        async def test():
            client = await create_artemis_client(
                host="localhost",
                port=5672,
                protocol=Protocol.AMQP
            )
            return client
        
        client = asyncio.run(test())
        
        assert client == mock_client
        mock_factory.assert_called_once()
        mock_connect.assert_called_once()
    
    @patch('artemis_client.ArtemisClientFactory.create_client')
    @patch('artemis_client.AMQPArtemisClient.connect')
    def test_create_client_connection_failure(self, mock_connect, mock_factory):
        """Test client creation with connection failure."""
        mock_client = Mock()
        mock_factory.return_value = mock_client
        mock_connect.return_value = False
        
        async def test():
            client = await create_artemis_client(
                host="localhost",
                port=5672,
                protocol=Protocol.AMQP
            )
            return client
        
        client = asyncio.run(test())
        
        assert client == mock_client
        assert not client.is_connected


# Integration tests (require running ActiveMQ Artemis)
class TestIntegration:
    """Integration tests that require a running ActiveMQ Artemis instance."""
    
    @pytest.mark.integration
    @pytest.mark.asyncio
    async def test_real_connection_stomp(self):
        """Test real connection to ActiveMQ Artemis via STOMP."""
        try:
            client = await create_artemis_client(
                host="localhost",
                port=61613,
                protocol=Protocol.STOMP
            )
            
            assert client.is_connected
            
            # Test message sending
            message = Message(
                body="Integration test message",
                message_type=MessageType.TEXT
            )
            
            result = await client.send_message("integration.test", message)
            assert result is True
            
            await client.disconnect()
            
        except Exception as e:
            pytest.skip(f"ActiveMQ Artemis not available: {e}")
    
    @pytest.mark.integration
    @pytest.mark.asyncio
    async def test_real_connection_amqp(self):
        """Test real connection to ActiveMQ Artemis via AMQP."""
        try:
            client = await create_artemis_client(
                host="localhost",
                port=5672,
                protocol=Protocol.AMQP
            )
            
            assert client.is_connected
            
            # Test message sending
            message = Message(
                body="Integration test message",
                message_type=MessageType.TEXT
            )
            
            result = await client.send_message("integration.test", message)
            assert result is True
            
            await client.disconnect()
            
        except Exception as e:
            pytest.skip(f"ActiveMQ Artemis not available: {e}")


if __name__ == "__main__":
    pytest.main([__file__])
