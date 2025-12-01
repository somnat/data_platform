"""
File Connector

Connector for reading data from file systems (Local, S3, Azure Blob, GCS).
Supports multiple file formats (CSV, JSON, Parquet, Avro).
"""

from typing import Any, Dict, Iterator, List, Optional
import logging
import io
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from .base_connector import BaseConnector, ConnectorStatus

logger = logging.getLogger(__name__)


class FileConnector(BaseConnector):
    """
    Connector for file systems.
    
    Supports:
    - Local file system
    - AWS S3
    - Azure Blob Storage
    - Google Cloud Storage
    - File formats: CSV, JSON, Parquet, Avro
    """
    
    def __init__(
        self,
        name: str,
        file_path: str,
        file_format: str = "csv",
        storage_type: str = "local",
        storage_config: Optional[Dict[str, Any]] = None,
        read_options: Optional[Dict[str, Any]] = None,
        **kwargs
    ):
        """
        Initialize file connector.
        
        Args:
            name: Connector name
            file_path: Path to file (local path or cloud URI)
            file_format: File format ('csv', 'json', 'parquet', 'avro')
            storage_type: Storage type ('local', 's3', 'azure', 'gcs')
            storage_config: Storage-specific configuration
            read_options: File format-specific read options
            **kwargs: Additional configuration
        """
        config = {
            "file_path": file_path,
            "file_format": file_format.lower(),
            "storage_type": storage_type.lower(),
            "storage_config": storage_config or {},
            "read_options": read_options or {},
            **kwargs
        }
        super().__init__(name, config)
        
        self.file_path = file_path
        self.file_format = file_format.lower()
        self.storage_type = storage_type.lower()
        self.storage_config = storage_config or {}
        self.read_options = read_options or {}
        
        self.storage_client = None
        self.file_exists = False
    
    def connect(self) -> bool:
        """
        Initialize storage client and verify file existence.
        
        Returns:
            True if connection successful
        """
        try:
            self.logger.info(f"Connecting to file storage: {self.name}")
            self.status = ConnectorStatus.CONNECTING
            
            # Initialize storage client based on type
            if self.storage_type == "s3":
                self._init_s3_client()
            elif self.storage_type == "azure":
                self._init_azure_client()
            elif self.storage_type == "gcs":
                self._init_gcs_client()
            elif self.storage_type == "local":
                self._init_local_client()
            else:
                raise ValueError(f"Unsupported storage type: {self.storage_type}")
            
            # Verify file exists
            self.file_exists = self._check_file_exists()
            
            if not self.file_exists:
                self.logger.warning(f"File not found: {self.file_path}")
                self.status = ConnectorStatus.ERROR
                return False
            
            self.status = ConnectorStatus.CONNECTED
            self.logger.info(f"Successfully connected to file storage: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect to file storage {self.name}: {str(e)}")
            self.status = ConnectorStatus.ERROR
            return False
    
    def disconnect(self) -> bool:
        """
        Close storage client.
        
        Returns:
            True if disconnection successful
        """
        try:
            self.storage_client = None
            self.status = ConnectorStatus.DISCONNECTED
            self.logger.info(f"Disconnected from file storage: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error disconnecting from file storage {self.name}: {str(e)}")
            return False
    
    def test_connection(self) -> bool:
        """
        Test file storage connection.
        
        Returns:
            True if connection is valid
        """
        return self.file_exists and self.status == ConnectorStatus.CONNECTED
    
    def read(self, batch_size: int = 1000, **kwargs) -> Iterator[List[Dict[str, Any]]]:
        """
        Read data from file in batches.
        
        Args:
            batch_size: Number of records per batch
            **kwargs: Additional parameters
        
        Yields:
            Batches of records as list of dictionaries
        """
        if self.status != ConnectorStatus.CONNECTED:
            raise RuntimeError("Not connected to storage. Call connect() first.")
        
        self.metrics.start()
        
        try:
            self.logger.info(f"Reading file: {self.file_path}")
            
            if self.file_format == "csv":
                yield from self._read_csv(batch_size)
            elif self.file_format == "json":
                yield from self._read_json(batch_size)
            elif self.file_format == "parquet":
                yield from self._read_parquet(batch_size)
            elif self.file_format == "avro":
                yield from self._read_avro(batch_size)
            else:
                raise ValueError(f"Unsupported file format: {self.file_format}")
            
            self.metrics.end()
            self.logger.info(
                f"Completed reading file {self.name}. "
                f"Records: {self.metrics.records_read}, "
                f"Duration: {self.metrics.duration():.2f}s"
            )
            
        except Exception as e:
            self.metrics.errors += 1
            self.metrics.end()
            self.logger.error(f"Error reading file {self.name}: {str(e)}")
            raise
    
    def _read_csv(self, batch_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Read CSV file in batches"""
        file_obj = self._get_file_object()
        
        # Default CSV options
        csv_options = {
            "encoding": "utf-8",
            "chunksize": batch_size,
            **self.read_options
        }
        
        for chunk in pd.read_csv(file_obj, **csv_options):
            records = chunk.to_dict(orient="records")
            self.metrics.records_read += len(records)
            yield records
    
    def _read_json(self, batch_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Read JSON file in batches"""
        file_obj = self._get_file_object()
        
        # Default JSON options
        json_options = {
            "orient": "records",
            "lines": self.read_options.get("lines", False),
            "chunksize": batch_size,
            **self.read_options
        }
        
        if json_options["lines"]:
            # JSONL format - read line by line
            for chunk in pd.read_json(file_obj, **json_options):
                records = chunk.to_dict(orient="records")
                self.metrics.records_read += len(records)
                yield records
        else:
            # Regular JSON - read entire file
            df = pd.read_json(file_obj, **{k: v for k, v in json_options.items() if k != "chunksize"})
            
            # Yield in batches
            for i in range(0, len(df), batch_size):
                chunk = df.iloc[i:i + batch_size]
                records = chunk.to_dict(orient="records")
                self.metrics.records_read += len(records)
                yield records
    
    def _read_parquet(self, batch_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Read Parquet file in batches"""
        file_obj = self._get_file_object()
        
        parquet_file = pq.ParquetFile(file_obj)
        
        # Read in row groups
        for batch in parquet_file.iter_batches(batch_size=batch_size):
            df = batch.to_pandas()
            records = df.to_dict(orient="records")
            self.metrics.records_read += len(records)
            yield records
    
    def _read_avro(self, batch_size: int) -> Iterator[List[Dict[str, Any]]]:
        """Read Avro file in batches"""
        try:
            import fastavro
        except ImportError:
            raise ImportError("fastavro package is required for Avro support")
        
        file_obj = self._get_file_object()
        
        batch = []
        for record in fastavro.reader(file_obj):
            batch.append(record)
            self.metrics.records_read += 1
            
            if len(batch) >= batch_size:
                yield batch
                batch = []
        
        if batch:
            yield batch
    
    def _get_file_object(self):
        """Get file object based on storage type"""
        if self.storage_type == "local":
            return open(self.file_path, "rb")
        elif self.storage_type == "s3":
            return self._get_s3_file_object()
        elif self.storage_type == "azure":
            return self._get_azure_file_object()
        elif self.storage_type == "gcs":
            return self._get_gcs_file_object()
    
    def _init_local_client(self):
        """Initialize local file system client"""
        self.storage_client = "local"
    
    def _init_s3_client(self):
        """Initialize S3 client"""
        import boto3
        
        self.storage_client = boto3.client(
            "s3",
            aws_access_key_id=self.storage_config.get("access_key_id"),
            aws_secret_access_key=self.storage_config.get("secret_access_key"),
            region_name=self.storage_config.get("region", "us-east-1")
        )
    
    def _init_azure_client(self):
        """Initialize Azure Blob Storage client"""
        from azure.storage.blob import BlobServiceClient
        
        connection_string = self.storage_config.get("connection_string")
        if connection_string:
            self.storage_client = BlobServiceClient.from_connection_string(connection_string)
        else:
            account_name = self.storage_config.get("account_name")
            account_key = self.storage_config.get("account_key")
            account_url = f"https://{account_name}.blob.core.windows.net"
            self.storage_client = BlobServiceClient(account_url, credential=account_key)
    
    def _init_gcs_client(self):
        """Initialize GCS client"""
        from google.cloud import storage
        
        credentials_path = self.storage_config.get("credentials_path")
        if credentials_path:
            self.storage_client = storage.Client.from_service_account_json(credentials_path)
        else:
            self.storage_client = storage.Client(project=self.storage_config.get("project_id"))
    
    def _check_file_exists(self) -> bool:
        """Check if file exists"""
        if self.storage_type == "local":
            return Path(self.file_path).exists()
        elif self.storage_type == "s3":
            return self._check_s3_file_exists()
        elif self.storage_type == "azure":
            return self._check_azure_file_exists()
        elif self.storage_type == "gcs":
            return self._check_gcs_file_exists()
        return False
    
    def _check_s3_file_exists(self) -> bool:
        """Check if S3 file exists"""
        try:
            bucket, key = self._parse_s3_path(self.file_path)
            self.storage_client.head_object(Bucket=bucket, Key=key)
            return True
        except Exception:
            return False
    
    def _check_azure_file_exists(self) -> bool:
        """Check if Azure blob exists"""
        try:
            container, blob = self._parse_azure_path(self.file_path)
            blob_client = self.storage_client.get_blob_client(container=container, blob=blob)
            return blob_client.exists()
        except Exception:
            return False
    
    def _check_gcs_file_exists(self) -> bool:
        """Check if GCS file exists"""
        try:
            bucket_name, blob_name = self._parse_gcs_path(self.file_path)
            bucket = self.storage_client.bucket(bucket_name)
            blob = bucket.blob(blob_name)
            return blob.exists()
        except Exception:
            return False
    
    def _get_s3_file_object(self):
        """Get S3 file as file-like object"""
        bucket, key = self._parse_s3_path(self.file_path)
        obj = self.storage_client.get_object(Bucket=bucket, Key=key)
        return obj["Body"]
    
    def _get_azure_file_object(self):
        """Get Azure blob as file-like object"""
        container, blob = self._parse_azure_path(self.file_path)
        blob_client = self.storage_client.get_blob_client(container=container, blob=blob)
        stream = blob_client.download_blob()
        return io.BytesIO(stream.readall())
    
    def _get_gcs_file_object(self):
        """Get GCS file as file-like object"""
        bucket_name, blob_name = self._parse_gcs_path(self.file_path)
        bucket = self.storage_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        return io.BytesIO(blob.download_as_bytes())
    
    @staticmethod
    def _parse_s3_path(path: str) -> tuple:
        """Parse S3 path into bucket and key"""
        # s3://bucket/key/path
        path = path.replace("s3://", "")
        parts = path.split("/", 1)
        return parts[0], parts[1] if len(parts) > 1 else ""
    
    @staticmethod
    def _parse_azure_path(path: str) -> tuple:
        """Parse Azure path into container and blob"""
        # azure://container/blob/path or https://account.blob.core.windows.net/container/blob
        if path.startswith("azure://"):
            path = path.replace("azure://", "")
            parts = path.split("/", 1)
            return parts[0], parts[1] if len(parts) > 1 else ""
        else:
            # Parse from URL
            parts = path.split("/")
            container = parts[3] if len(parts) > 3 else ""
            blob = "/".join(parts[4:]) if len(parts) > 4 else ""
            return container, blob
    
    @staticmethod
    def _parse_gcs_path(path: str) -> tuple:
        """Parse GCS path into bucket and blob"""
        # gs://bucket/blob/path
        path = path.replace("gs://", "").replace("gcs://", "")
        parts = path.split("/", 1)
        return parts[0], parts[1] if len(parts) > 1 else ""
    
    def get_schema(self) -> Dict[str, Any]:
        """
        Get schema information from file.
        
        Returns:
            Dictionary containing schema information
        """
        try:
            if self.file_format == "parquet":
                file_obj = self._get_file_object()
                parquet_file = pq.ParquetFile(file_obj)
                schema = parquet_file.schema_arrow
                
                return {
                    "file_path": self.file_path,
                    "file_format": self.file_format,
                    "num_rows": parquet_file.metadata.num_rows,
                    "columns": [{"name": field.name, "type": str(field.type)} for field in schema],
                }
            else:
                # For other formats, read first batch and infer schema
                first_batch = next(self.read(batch_size=10))
                if first_batch:
                    columns = [{"name": key, "type": type(value).__name__} 
                              for key, value in first_batch[0].items()]
                    return {
                        "file_path": self.file_path,
                        "file_format": self.file_format,
                        "columns": columns,
                    }
                return {}
                
        except Exception as e:
            self.logger.error(f"Error getting schema for {self.name}: {str(e)}")
            return {}
