"""
Stream Connector

Connector for reading data from streaming sources (Kafka, RabbitMQ, Kinesis).
Supports real-time data ingestion with offset management and error handling.
"""

from typing import Any, Dict, Iterator, List, Optional
import logging
import json
from datetime import datetime

from .base_connector import BaseConnector, ConnectorStatus

logger = logging.getLogger(__name__)


class StreamConnector(BaseConnector):
    """
    Connector for streaming data sources.
    
    Supports:
    - Apache Kafka
    - RabbitMQ
    - AWS Kinesis
    - Custom message deserialization
    """
    
    def __init__(
        self,
        name: str,
        stream_type: str,
        stream_config: Dict[str, Any],
        topic: Optional[str] = None,
        queue: Optional[str] = None,
        deserializer: str = "json",
        **kwargs
    ):
        """
        Initialize stream connector.
        
        Args:
            name: Connector name
            stream_type: Stream type ('kafka', 'rabbitmq', 'kinesis')
            stream_config: Stream-specific configuration
            topic: Kafka topic or Kinesis stream name
            queue: RabbitMQ queue name
            deserializer: Message deserializer ('json', 'avro', 'string')
            **kwargs: Additional configuration
        """
        config = {
            "stream_type": stream_type.lower(),
            "stream_config": stream_config,
            "topic": topic,
            "queue": queue,
            "deserializer": deserializer,
            **kwargs
        }
        super().__init__(name, config)
        
        self.stream_type = stream_type.lower()
        self.stream_config = stream_config
        self.topic = topic
        self.queue = queue
        self.deserializer = deserializer
        
        self.consumer = None
        self.connection = None
        self.channel = None
    
    def connect(self) -> bool:
        """
        Connect to streaming source.
        
        Returns:
            True if connection successful
        """
        try:
            self.logger.info(f"Connecting to stream: {self.name}")
            self.status = ConnectorStatus.CONNECTING
            
            if self.stream_type == "kafka":
                self._connect_kafka()
            elif self.stream_type == "rabbitmq":
                self._connect_rabbitmq()
            elif self.stream_type == "kinesis":
                self._connect_kinesis()
            else:
                raise ValueError(f"Unsupported stream type: {self.stream_type}")
            
            self.status = ConnectorStatus.CONNECTED
            self.logger.info(f"Successfully connected to stream: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect to stream {self.name}: {str(e)}")
            self.status = ConnectorStatus.ERROR
            return False
    
    def disconnect(self) -> bool:
        """
        Disconnect from streaming source.
        
        Returns:
            True if disconnection successful
        """
        try:
            if self.stream_type == "kafka" and self.consumer:
                self.consumer.close()
                self.consumer = None
            elif self.stream_type == "rabbitmq":
                if self.channel:
                    self.channel.close()
                if self.connection:
                    self.connection.close()
                self.channel = None
                self.connection = None
            elif self.stream_type == "kinesis" and self.consumer:
                self.consumer = None
            
            self.status = ConnectorStatus.DISCONNECTED
            self.logger.info(f"Disconnected from stream: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error disconnecting from stream {self.name}: {str(e)}")
            return False
    
    def test_connection(self) -> bool:
        """
        Test stream connection.
        
        Returns:
            True if connection is valid
        """
        return self.status == ConnectorStatus.CONNECTED and self.consumer is not None
    
    def read(self, batch_size: int = 1000, **kwargs) -> Iterator[List[Dict[str, Any]]]:
        """
        Read messages from stream in batches.
        
        Args:
            batch_size: Number of messages per batch
            **kwargs: Additional parameters (timeout, max_messages, etc.)
        
        Yields:
            Batches of messages as list of dictionaries
        """
        if self.status != ConnectorStatus.CONNECTED:
            raise RuntimeError("Not connected to stream. Call connect() first.")
        
        self.metrics.start()
        
        try:
            timeout = kwargs.get("timeout", 1000)  # milliseconds
            max_messages = kwargs.get("max_messages")
            
            if self.stream_type == "kafka":
                yield from self._read_kafka(batch_size, timeout, max_messages)
            elif self.stream_type == "rabbitmq":
                yield from self._read_rabbitmq(batch_size, timeout, max_messages)
            elif self.stream_type == "kinesis":
                yield from self._read_kinesis(batch_size, max_messages)
            
            self.metrics.end()
            self.logger.info(
                f"Completed reading from stream {self.name}. "
                f"Messages: {self.metrics.records_read}, "
                f"Duration: {self.metrics.duration():.2f}s"
            )
            
        except Exception as e:
            self.metrics.errors += 1
            self.metrics.end()
            self.logger.error(f"Error reading from stream {self.name}: {str(e)}")
            raise
    
    def _connect_kafka(self):
        """Connect to Kafka"""
        from kafka import KafkaConsumer
        
        self.consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.stream_config.get("bootstrap_servers", "localhost:9092"),
            group_id=self.stream_config.get("group_id", "exo-gravity"),
            auto_offset_reset=self.stream_config.get("auto_offset_reset", "earliest"),
            enable_auto_commit=self.stream_config.get("enable_auto_commit", True),
            max_poll_records=self.stream_config.get("max_poll_records", 500),
            consumer_timeout_ms=self.stream_config.get("consumer_timeout_ms", 1000),
        )
    
    def _connect_rabbitmq(self):
        """Connect to RabbitMQ"""
        import pika
        
        credentials = pika.PlainCredentials(
            self.stream_config.get("user", "guest"),
            self.stream_config.get("password", "guest")
        )
        
        parameters = pika.ConnectionParameters(
            host=self.stream_config.get("host", "localhost"),
            port=self.stream_config.get("port", 5672),
            virtual_host=self.stream_config.get("virtual_host", "/"),
            credentials=credentials
        )
        
        self.connection = pika.BlockingConnection(parameters)
        self.channel = self.connection.channel()
        
        # Declare queue
        self.channel.queue_declare(queue=self.queue, durable=True)
    
    def _connect_kinesis(self):
        """Connect to AWS Kinesis"""
        import boto3
        
        self.consumer = boto3.client(
            "kinesis",
            region_name=self.stream_config.get("region", "us-east-1"),
            aws_access_key_id=self.stream_config.get("access_key_id"),
            aws_secret_access_key=self.stream_config.get("secret_access_key")
        )
    
    def _read_kafka(
        self,
        batch_size: int,
        timeout: int,
        max_messages: Optional[int]
    ) -> Iterator[List[Dict[str, Any]]]:
        """Read messages from Kafka"""
        batch = []
        total_read = 0
        
        for message in self.consumer:
            try:
                # Deserialize message
                record = self._deserialize_message(message.value)
                
                # Add metadata
                record["_metadata"] = {
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "timestamp": message.timestamp,
                    "key": message.key.decode() if message.key else None
                }
                
                batch.append(record)
                self.metrics.records_read += 1
                total_read += 1
                
                # Yield batch if full
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
                
                # Stop if max_messages reached
                if max_messages and total_read >= max_messages:
                    break
                    
            except Exception as e:
                self.logger.error(f"Error processing Kafka message: {str(e)}")
                self.metrics.errors += 1
                continue
        
        # Yield remaining messages
        if batch:
            yield batch
    
    def _read_rabbitmq(
        self,
        batch_size: int,
        timeout: int,
        max_messages: Optional[int]
    ) -> Iterator[List[Dict[str, Any]]]:
        """Read messages from RabbitMQ"""
        batch = []
        total_read = 0
        
        while True:
            if max_messages and total_read >= max_messages:
                break
            
            method_frame, properties, body = self.channel.basic_get(queue=self.queue, auto_ack=False)
            
            if method_frame is None:
                # No more messages
                break
            
            try:
                # Deserialize message
                record = self._deserialize_message(body)
                
                # Add metadata
                record["_metadata"] = {
                    "delivery_tag": method_frame.delivery_tag,
                    "exchange": method_frame.exchange,
                    "routing_key": method_frame.routing_key,
                    "message_id": properties.message_id,
                    "timestamp": properties.timestamp,
                }
                
                batch.append(record)
                self.metrics.records_read += 1
                total_read += 1
                
                # Acknowledge message
                self.channel.basic_ack(delivery_tag=method_frame.delivery_tag)
                
                # Yield batch if full
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
                    
            except Exception as e:
                self.logger.error(f"Error processing RabbitMQ message: {str(e)}")
                self.metrics.errors += 1
                # Reject message
                self.channel.basic_nack(delivery_tag=method_frame.delivery_tag, requeue=True)
                continue
        
        # Yield remaining messages
        if batch:
            yield batch
    
    def _read_kinesis(
        self,
        batch_size: int,
        max_messages: Optional[int]
    ) -> Iterator[List[Dict[str, Any]]]:
        """Read messages from AWS Kinesis"""
        # Get shard iterator
        response = self.consumer.describe_stream(StreamName=self.topic)
        shard_id = response["StreamDescription"]["Shards"][0]["ShardId"]
        
        shard_iterator_response = self.consumer.get_shard_iterator(
            StreamName=self.topic,
            ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON"
        )
        
        shard_iterator = shard_iterator_response["ShardIterator"]
        batch = []
        total_read = 0
        
        while shard_iterator:
            if max_messages and total_read >= max_messages:
                break
            
            response = self.consumer.get_records(
                ShardIterator=shard_iterator,
                Limit=min(batch_size, max_messages - total_read if max_messages else batch_size)
            )
            
            for record in response["Records"]:
                try:
                    # Deserialize message
                    data = self._deserialize_message(record["Data"])
                    
                    # Add metadata
                    data["_metadata"] = {
                        "sequence_number": record["SequenceNumber"],
                        "partition_key": record["PartitionKey"],
                        "timestamp": record["ApproximateArrivalTimestamp"].isoformat(),
                    }
                    
                    batch.append(data)
                    self.metrics.records_read += 1
                    total_read += 1
                    
                    # Yield batch if full
                    if len(batch) >= batch_size:
                        yield batch
                        batch = []
                        
                except Exception as e:
                    self.logger.error(f"Error processing Kinesis record: {str(e)}")
                    self.metrics.errors += 1
                    continue
            
            # Get next shard iterator
            shard_iterator = response.get("NextShardIterator")
            
            # Break if no more records
            if not response["Records"]:
                break
        
        # Yield remaining messages
        if batch:
            yield batch
    
    def _deserialize_message(self, message_bytes: bytes) -> Dict[str, Any]:
        """
        Deserialize message based on configured deserializer.
        
        Args:
            message_bytes: Raw message bytes
        
        Returns:
            Deserialized message as dictionary
        """
        if self.deserializer == "json":
            return json.loads(message_bytes.decode("utf-8"))
        elif self.deserializer == "string":
            return {"message": message_bytes.decode("utf-8")}
        elif self.deserializer == "avro":
            # Implement Avro deserialization
            try:
                import fastavro
                import io
                return fastavro.schemaless_reader(io.BytesIO(message_bytes), self.stream_config.get("avro_schema"))
            except ImportError:
                raise ImportError("fastavro package is required for Avro deserialization")
        else:
            # Return raw bytes
            return {"data": message_bytes}
    
    def get_schema(self) -> Dict[str, Any]:
        """
        Get schema information from stream.
        
        Returns:
            Dictionary containing basic stream information
        """
        return {
            "stream_type": self.stream_type,
            "topic": self.topic,
            "queue": self.queue,
            "deserializer": self.deserializer,
        }
