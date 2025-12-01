"""
API Connector

Connector for reading data from REST APIs.
Supports pagination, authentication, rate limiting, and retry logic.
"""

from typing import Any, Dict, Iterator, List, Optional
import time
import logging
from urllib.parse import urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .base_connector import BaseConnector, ConnectorStatus

logger = logging.getLogger(__name__)


class APIConnector(BaseConnector):
    """
    Connector for REST APIs.
    
    Supports:
    - Multiple authentication methods (API Key, Bearer Token, Basic Auth, OAuth2)
    - Pagination (offset, cursor, page-based)
    - Rate limiting
    - Automatic retries with exponential backoff
    - Custom headers and parameters
    """
    
    def __init__(
        self,
        name: str,
        base_url: str,
        endpoint: str,
        auth_type: str = "none",
        auth_config: Optional[Dict[str, Any]] = None,
        pagination_type: str = "none",
        pagination_config: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        rate_limit: int = 100,
        **kwargs
    ):
        """
        Initialize API connector.
        
        Args:
            name: Connector name
            base_url: Base URL of the API
            endpoint: API endpoint path
            auth_type: Authentication type ('none', 'api_key', 'bearer', 'basic', 'oauth2')
            auth_config: Authentication configuration
            pagination_type: Pagination type ('none', 'offset', 'cursor', 'page')
            pagination_config: Pagination configuration
            headers: Custom HTTP headers
            params: Query parameters
            rate_limit: Maximum requests per minute
            **kwargs: Additional configuration
        """
        config = {
            "base_url": base_url,
            "endpoint": endpoint,
            "auth_type": auth_type,
            "auth_config": auth_config or {},
            "pagination_type": pagination_type,
            "pagination_config": pagination_config or {},
            "headers": headers or {},
            "params": params or {},
            "rate_limit": rate_limit,
            **kwargs
        }
        super().__init__(name, config)
        
        self.base_url = base_url.rstrip("/")
        self.endpoint = endpoint.lstrip("/")
        self.auth_type = auth_type
        self.auth_config = auth_config or {}
        self.pagination_type = pagination_type
        self.pagination_config = pagination_config or {}
        self.headers = headers or {}
        self.params = params or {}
        self.rate_limit = rate_limit
        
        self.session: Optional[requests.Session] = None
        self.last_request_time = 0.0
        self.request_count = 0
    
    def connect(self) -> bool:
        """
        Initialize HTTP session with retry logic.
        
        Returns:
            True if connection successful
        """
        try:
            self.logger.info(f"Initializing API connector: {self.name}")
            self.status = ConnectorStatus.CONNECTING
            
            # Create session with retry logic
            self.session = requests.Session()
            
            retry_strategy = Retry(
                total=self.config.get("max_retries", 3),
                backoff_factor=self.config.get("backoff_factor", 1),
                status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=["HEAD", "GET", "OPTIONS", "POST"]
            )
            
            adapter = HTTPAdapter(max_retries=retry_strategy)
            self.session.mount("http://", adapter)
            self.session.mount("https://", adapter)
            
            # Set up authentication
            self._setup_auth()
            
            # Set default headers
            self.session.headers.update(self.headers)
            
            self.status = ConnectorStatus.CONNECTED
            self.logger.info(f"Successfully initialized API connector: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to initialize API connector {self.name}: {str(e)}")
            self.status = ConnectorStatus.ERROR
            return False
    
    def disconnect(self) -> bool:
        """
        Close HTTP session.
        
        Returns:
            True if disconnection successful
        """
        try:
            if self.session:
                self.session.close()
                self.session = None
            
            self.status = ConnectorStatus.DISCONNECTED
            self.logger.info(f"Disconnected API connector: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error disconnecting API connector {self.name}: {str(e)}")
            return False
    
    def test_connection(self) -> bool:
        """
        Test API connection.
        
        Returns:
            True if connection is valid
        """
        try:
            if not self.session:
                return False
            
            url = urljoin(self.base_url + "/", self.endpoint)
            response = self.session.head(url, timeout=10)
            
            # Accept 200, 404, or 405 (some APIs don't support HEAD)
            return response.status_code in [200, 404, 405]
            
        except requests.RequestException as e:
            self.logger.error(f"Connection test failed for {self.name}: {str(e)}")
            return False
    
    def read(self, batch_size: int = 1000, **kwargs) -> Iterator[List[Dict[str, Any]]]:
        """
        Read data from API in batches with pagination.
        
        Args:
            batch_size: Number of records per batch (for pagination)
            **kwargs: Additional parameters
        
        Yields:
            Batches of records as list of dictionaries
        """
        if not self.session:
            raise RuntimeError("Not connected to API. Call connect() first.")
        
        self.metrics.start()
        
        try:
            url = urljoin(self.base_url + "/", self.endpoint)
            
            if self.pagination_type == "none":
                # Single request
                data = self._make_request(url, self.params)
                records = self._extract_records(data)
                self.metrics.records_read += len(records)
                yield records
                
            elif self.pagination_type == "offset":
                # Offset-based pagination
                yield from self._paginate_offset(url, batch_size)
                
            elif self.pagination_type == "page":
                # Page-based pagination
                yield from self._paginate_page(url, batch_size)
                
            elif self.pagination_type == "cursor":
                # Cursor-based pagination
                yield from self._paginate_cursor(url, batch_size)
            
            self.metrics.end()
            self.logger.info(
                f"Completed reading from API {self.name}. "
                f"Records: {self.metrics.records_read}, "
                f"Duration: {self.metrics.duration():.2f}s"
            )
            
        except requests.RequestException as e:
            self.metrics.errors += 1
            self.metrics.end()
            self.logger.error(f"Error reading from API {self.name}: {str(e)}")
            raise
    
    def _make_request(self, url: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """
        Make HTTP request with rate limiting.
        
        Args:
            url: Request URL
            params: Query parameters
        
        Returns:
            Response data as dictionary
        """
        # Rate limiting
        self._apply_rate_limit()
        
        method = self.config.get("method", "GET").upper()
        timeout = self.config.get("timeout", 30)
        
        if method == "GET":
            response = self.session.get(url, params=params, timeout=timeout)
        elif method == "POST":
            response = self.session.post(url, json=params, timeout=timeout)
        else:
            raise ValueError(f"Unsupported HTTP method: {method}")
        
        response.raise_for_status()
        self.request_count += 1
        
        return response.json()
    
    def _apply_rate_limit(self):
        """Apply rate limiting between requests"""
        if self.rate_limit <= 0:
            return
        
        min_interval = 60.0 / self.rate_limit  # seconds between requests
        elapsed = time.time() - self.last_request_time
        
        if elapsed < min_interval:
            time.sleep(min_interval - elapsed)
        
        self.last_request_time = time.time()
    
    def _setup_auth(self):
        """Set up authentication based on auth_type"""
        if self.auth_type == "api_key":
            key_name = self.auth_config.get("key_name", "api_key")
            key_value = self.auth_config.get("key_value")
            location = self.auth_config.get("location", "header")  # or "query"
            
            if location == "header":
                self.session.headers[key_name] = key_value
            else:
                self.params[key_name] = key_value
                
        elif self.auth_type == "bearer":
            token = self.auth_config.get("token")
            self.session.headers["Authorization"] = f"Bearer {token}"
            
        elif self.auth_type == "basic":
            username = self.auth_config.get("username")
            password = self.auth_config.get("password")
            self.session.auth = (username, password)
    
    def _extract_records(self, data: Any) -> List[Dict[str, Any]]:
        """
        Extract records from API response.
        
        Args:
            data: API response data
        
        Returns:
            List of records
        """
        records_path = self.config.get("records_path", "data")
        
        if records_path:
            # Navigate nested structure
            for key in records_path.split("."):
                data = data.get(key, [])
        
        # Ensure data is a list
        if isinstance(data, list):
            return data
        elif isinstance(data, dict):
            return [data]
        else:
            return []
    
    def _paginate_offset(self, url: str, batch_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Offset-based pagination"""
        offset = 0
        offset_param = self.pagination_config.get("offset_param", "offset")
        limit_param = self.pagination_config.get("limit_param", "limit")
        
        while True:
            params = {**self.params, offset_param: offset, limit_param: batch_size}
            data = self._make_request(url, params)
            records = self._extract_records(data)
            
            if not records:
                break
            
            self.metrics.records_read += len(records)
            yield records
            
            if len(records) < batch_size:
                break
            
            offset += batch_size
    
    def _paginate_page(self, url: str, batch_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Page-based pagination"""
        page = self.pagination_config.get("start_page", 1)
        page_param = self.pagination_config.get("page_param", "page")
        size_param = self.pagination_config.get("size_param", "page_size")
        
        while True:
            params = {**self.params, page_param: page, size_param: batch_size}
            data = self._make_request(url, params)
            records = self._extract_records(data)
            
            if not records:
                break
            
            self.metrics.records_read += len(records)
            yield records
            
            if len(records) < batch_size:
                break
            
            page += 1
    
    def _paginate_cursor(self, url: str, batch_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Cursor-based pagination"""
        cursor = self.pagination_config.get("initial_cursor")
        cursor_param = self.pagination_config.get("cursor_param", "cursor")
        cursor_path = self.pagination_config.get("cursor_path", "next_cursor")
        
        while True:
            params = {**self.params}
            if cursor:
                params[cursor_param] = cursor
            
            data = self._make_request(url, params)
            records = self._extract_records(data)
            
            if not records:
                break
            
            self.metrics.records_read += len(records)
            yield records
            
            # Get next cursor
            cursor = self._extract_cursor(data, cursor_path)
            if not cursor:
                break
    
    def _extract_cursor(self, data: Dict[str, Any], cursor_path: str) -> Optional[str]:
        """Extract next cursor from response"""
        for key in cursor_path.split("."):
            data = data.get(key)
            if data is None:
                return None
        return data
    
    def get_schema(self) -> Dict[str, Any]:
        """
        Get schema information (limited for APIs).
        
        Returns:
            Dictionary containing basic API information
        """
        return {
            "base_url": self.base_url,
            "endpoint": self.endpoint,
            "method": self.config.get("method", "GET"),
            "auth_type": self.auth_type,
            "pagination_type": self.pagination_type,
        }
