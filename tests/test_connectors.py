"""
Test Suite for Upstream Connectors
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
from src.connectors.upstream.database_connector import DatabaseConnector
from src.connectors.upstream.api_connector import APIConnector
from src.connectors.upstream.file_connector import FileConnector


class TestDatabaseConnector:
    """Test cases for DatabaseConnector"""
    
    def test_initialization(self):
        """Test connector initialization"""
        connector = DatabaseConnector(
            name="test_db",
            connection_string="postgresql://localhost/test",
            table="users"
        )
        
        assert connector.name == "test_db"
        assert connector.table == "users"
        assert connector.status.value == "disconnected"
    
    @patch('src.connectors.upstream.database_connector.create_engine')
    def test_connect_success(self, mock_create_engine):
        """Test successful database connection"""
        mock_engine = MagicMock()
        mock_create_engine.return_value = mock_engine
        
        connector = DatabaseConnector(
            name="test_db",
            connection_string="postgresql://localhost/test",
            table="users"
        )
        
        result = connector.connect()
        
        assert result is True
        assert connector.status.value == "connected"
        mock_create_engine.assert_called_once()
    
    def test_build_query_with_table(self):
        """Test query building from table name"""
        connector = DatabaseConnector(
            name="test_db",
            connection_string="postgresql://localhost/test",
            table="users"
        )
        
        query = connector._build_query()
        assert "SELECT * FROM users" in query
    
    def test_build_query_with_incremental(self):
        """Test query building with incremental loading"""
        connector = DatabaseConnector(
            name="test_db",
            connection_string="postgresql://localhost/test",
            table="users",
            incremental_column="updated_at",
            incremental_value="2024-01-01"
        )
        
        query = connector._build_query()
        assert "WHERE updated_at > '2024-01-01'" in query


class TestAPIConnector:
    """Test cases for APIConnector"""
    
    def test_initialization(self):
        """Test connector initialization"""
        connector = APIConnector(
            name="test_api",
            base_url="https://api.example.com",
            endpoint="/users"
        )
        
        assert connector.name == "test_api"
        assert connector.base_url == "https://api.example.com"
        assert connector.endpoint == "users"
    
    def test_setup_auth_api_key(self):
        """Test API key authentication setup"""
        connector = APIConnector(
            name="test_api",
            base_url="https://api.example.com",
            endpoint="/users",
            auth_type="api_key",
            auth_config={"key_name": "X-API-Key", "key_value": "test123"}
        )
        
        connector.connect()
        assert "X-API-Key" in connector.session.headers
    
    def test_setup_auth_bearer(self):
        """Test Bearer token authentication setup"""
        connector = APIConnector(
            name="test_api",
            base_url="https://api.example.com",
            endpoint="/users",
            auth_type="bearer",
            auth_config={"token": "test_token"}
        )
        
        connector.connect()
        assert "Authorization" in connector.session.headers
        assert connector.session.headers["Authorization"] == "Bearer test_token"


class TestFileConnector:
    """Test cases for FileConnector"""
    
    def test_initialization(self):
        """Test connector initialization"""
        connector = FileConnector(
            name="test_file",
            file_path="/data/test.csv",
            file_format="csv",
            storage_type="local"
        )
        
        assert connector.name == "test_file"
        assert connector.file_path == "/data/test.csv"
        assert connector.file_format == "csv"
    
    def test_parse_s3_path(self):
        """Test S3 path parsing"""
        bucket, key = FileConnector._parse_s3_path("s3://my-bucket/path/to/file.csv")
        
        assert bucket == "my-bucket"
        assert key == "path/to/file.csv"
    
    def test_parse_gcs_path(self):
        """Test GCS path parsing"""
        bucket, blob = FileConnector._parse_gcs_path("gs://my-bucket/path/to/file.csv")
        
        assert bucket == "my-bucket"
        assert blob == "path/to/file.csv"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
