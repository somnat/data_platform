"""
Base Connector Abstract Class

This module defines the abstract base class for all upstream data connectors.
All upstream connectors must inherit from this class and implement its methods.
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, Iterator, List, Optional
from datetime import datetime
from enum import Enum
import logging

logger = logging.getLogger(__name__)


class ConnectorStatus(Enum):
    """Connector connection status"""
    DISCONNECTED = "disconnected"
    CONNECTED = "connected"
    ERROR = "error"
    CONNECTING = "connecting"


class ConnectorMetrics:
    """Metrics for connector operations"""
    
    def __init__(self):
        self.records_read = 0
        self.bytes_read = 0
        self.errors = 0
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
    
    def start(self):
        """Start timing the operation"""
        self.start_time = datetime.utcnow()
    
    def end(self):
        """End timing the operation"""
        self.end_time = datetime.utcnow()
    
    def duration(self) -> Optional[float]:
        """Get operation duration in seconds"""
        if self.start_time and self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert metrics to dictionary"""
        return {
            "records_read": self.records_read,
            "bytes_read": self.bytes_read,
            "errors": self.errors,
            "duration_seconds": self.duration(),
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
        }


class BaseConnector(ABC):
    """
    Abstract base class for all upstream data connectors.
    
    All connectors must implement the following methods:
    - connect(): Establish connection to the data source
    - disconnect(): Close connection to the data source
    - test_connection(): Test if connection is valid
    - read(): Read data from the source
    - get_schema(): Get schema information from the source
    """
    
    def __init__(self, name: str, config: Dict[str, Any]):
        """
        Initialize the connector.
        
        Args:
            name: Name of the connector instance
            config: Configuration dictionary for the connector
        """
        self.name = name
        self.config = config
        self.status = ConnectorStatus.DISCONNECTED
        self.metrics = ConnectorMetrics()
        self.logger = logging.getLogger(f"{__name__}.{self.__class__.__name__}")
    
    @abstractmethod
    def connect(self) -> bool:
        """
        Establish connection to the data source.
        
        Returns:
            True if connection successful, False otherwise
        """
        pass
    
    @abstractmethod
    def disconnect(self) -> bool:
        """
        Close connection to the data source.
        
        Returns:
            True if disconnection successful, False otherwise
        """
        pass
    
    @abstractmethod
    def test_connection(self) -> bool:
        """
        Test if the connection to the data source is valid.
        
        Returns:
            True if connection is valid, False otherwise
        """
        pass
    
    @abstractmethod
    def read(self, batch_size: int = 1000, **kwargs) -> Iterator[List[Dict[str, Any]]]:
        """
        Read data from the source in batches.
        
        Args:
            batch_size: Number of records to read per batch
            **kwargs: Additional parameters specific to the connector
        
        Yields:
            Batches of records as list of dictionaries
        """
        pass
    
    @abstractmethod
    def get_schema(self) -> Dict[str, Any]:
        """
        Get schema information from the data source.
        
        Returns:
            Dictionary containing schema information
        """
        pass
    
    def get_metadata(self) -> Dict[str, Any]:
        """
        Get metadata about the connector.
        
        Returns:
            Dictionary containing connector metadata
        """
        return {
            "name": self.name,
            "type": self.__class__.__name__,
            "status": self.status.value,
            "config": self._sanitize_config(self.config),
            "metrics": self.metrics.to_dict(),
        }
    
    def _sanitize_config(self, config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Sanitize configuration by removing sensitive information.
        
        Args:
            config: Configuration dictionary
        
        Returns:
            Sanitized configuration dictionary
        """
        sensitive_keys = ["password", "secret", "token", "key", "credential"]
        sanitized = {}
        
        for key, value in config.items():
            if any(sensitive in key.lower() for sensitive in sensitive_keys):
                sanitized[key] = "***REDACTED***"
            elif isinstance(value, dict):
                sanitized[key] = self._sanitize_config(value)
            else:
                sanitized[key] = value
        
        return sanitized
    
    def reset_metrics(self):
        """Reset connector metrics"""
        self.metrics = ConnectorMetrics()
    
    def __enter__(self):
        """Context manager entry"""
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.disconnect()
        return False
    
    def __repr__(self) -> str:
        """String representation of the connector"""
        return f"{self.__class__.__name__}(name='{self.name}', status='{self.status.value}')"
