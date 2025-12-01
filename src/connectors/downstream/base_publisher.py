"""
Base Publisher Abstract Class

This module defines the abstract base class for all downstream publishers.
All downstream publishers must inherit from this class and implement its methods.
"""

from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional
from datetime import datetime
from enum import Enum
import logging

logger = logging.getLogger(__name__)


class PublisherStatus(Enum):
    """Publisher connection status"""
    DISCONNECTED = "disconnected"
    CONNECTED = "connected"
    ERROR = "error"
    CONNECTING = "connecting"


class PublisherMetrics:
    """Metrics for publisher operations"""
    
    def __init__(self):
        self.records_written = 0
        self.bytes_written = 0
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
            "records_written": self.records_written,
            "bytes_written": self.bytes_written,
            "errors": self.errors,
            "duration_seconds": self.duration(),
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
        }


class BasePublisher(ABC):
    """
    Abstract base class for all downstream publishers.
    
    All publishers must implement the following methods:
    - connect(): Establish connection to the destination
    - disconnect(): Close connection to the destination
    - test_connection(): Test if connection is valid
    - write(): Write data to the destination
    """
    
    def __init__(self, name: str, config: Dict[str, Any]):
        """
        Initialize the publisher.
        
        Args:
            name: Name of the publisher instance
            config: Configuration dictionary for the publisher
        """
        self.name = name
        self.config = config
        self.status = PublisherStatus.DISCONNECTED
        self.metrics = PublisherMetrics()
        self.logger = logging.getLogger(f"{__name__}.{self.__class__.__name__}")
    
    @abstractmethod
    def connect(self) -> bool:
        """
        Establish connection to the destination.
        
        Returns:
            True if connection successful, False otherwise
        """
        pass
    
    @abstractmethod
    def disconnect(self) -> bool:
        """
        Close connection to the destination.
        
        Returns:
            True if disconnection successful, False otherwise
        """
        pass
    
    @abstractmethod
    def test_connection(self) -> bool:
        """
        Test if the connection to the destination is valid.
        
        Returns:
            True if connection is valid, False otherwise
        """
        pass
    
    @abstractmethod
    def write(self, records: List[Dict[str, Any]], **kwargs) -> int:
        """
        Write data to the destination.
        
        Args:
            records: List of records to write
            **kwargs: Additional parameters specific to the publisher
        
        Returns:
            Number of records successfully written
        """
        pass
    
    def get_metadata(self) -> Dict[str, Any]:
        """
        Get metadata about the publisher.
        
        Returns:
            Dictionary containing publisher metadata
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
        """Reset publisher metrics"""
        self.metrics = PublisherMetrics()
    
    def __enter__(self):
        """Context manager entry"""
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.disconnect()
        return False
    
    def __repr__(self) -> str:
        """String representation of the publisher"""
        return f"{self.__class__.__name__}(name='{self.name}', status='{self.status.value}')"
