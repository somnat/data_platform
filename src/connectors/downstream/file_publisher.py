"""
File Publisher

Publisher for writing data to file systems (Local, S3, Azure Blob, GCS).
Supports multiple file formats (CSV, JSON, Parquet).
"""

from typing import Any, Dict, List, Optional
import logging
from pathlib import Path
import io

import pandas as pd

from .base_publisher import BasePublisher, PublisherStatus

logger = logging.getLogger(__name__)


class FilePublisher(BasePublisher):
    """
    Publisher for file systems.
    
    Supports:
    - Local file system
    - AWS S3
    - Azure Blob Storage
    - Google Cloud Storage
    - File formats: CSV, JSON, Parquet
    """
    
    def __init__(
        self,
        name: str,
        file_path: str,
        file_format: str = "csv",
        storage_type: str = "local",
        storage_config: Optional[Dict[str, Any]] = None,
        write_options: Optional[Dict[str, Any]] = None,
        mode: str = "overwrite",
        **kwargs
    ):
        """
        Initialize file publisher.
        
        Args:
            name: Publisher name
            file_path: Path to write file
            file_format: File format ('csv', 'json', 'parquet')
            storage_type: Storage type ('local', 's3', 'azure', 'gcs')
            storage_config: Storage-specific configuration
            write_options: File format-specific write options
            mode: Write mode ('overwrite', 'append')
            **kwargs: Additional configuration
        """
        config = {
            "file_path": file_path,
            "file_format": file_format.lower(),
            "storage_type": storage_type.lower(),
            "storage_config": storage_config or {},
            "write_options": write_options or {},
            "mode": mode,
            **kwargs
        }
        super().__init__(name, config)
        
        self.file_path = file_path
        self.file_format = file_format.lower()
        self.storage_type = storage_type.lower()
        self.storage_config = storage_config or {}
        self.write_options = write_options or {}
        self.mode = mode
        
        self.storage_client = None
    
    def connect(self) -> bool:
        """Initialize storage client"""
        try:
            self.logger.info(f"Connecting to file storage: {self.name}")
            self.status = PublisherStatus.CONNECTING
            
            if self.storage_type == "s3":
                import boto3
                self.storage_client = boto3.client(
                    "s3",
                    aws_access_key_id=self.storage_config.get("access_key_id"),
                    aws_secret_access_key=self.storage_config.get("secret_access_key"),
                    region_name=self.storage_config.get("region", "us-east-1")
                )
            elif self.storage_type == "azure":
                from azure.storage.blob import BlobServiceClient
                connection_string = self.storage_config.get("connection_string")
                if connection_string:
                    self.storage_client = BlobServiceClient.from_connection_string(connection_string)
            elif self.storage_type == "gcs":
                from google.cloud import storage
                credentials_path = self.storage_config.get("credentials_path")
                if credentials_path:
                    self.storage_client = storage.Client.from_service_account_json(credentials_path)
                else:
                    self.storage_client = storage.Client(project=self.storage_config.get("project_id"))
            elif self.storage_type == "local":
                # Ensure directory exists
                Path(self.file_path).parent.mkdir(parents=True, exist_ok=True)
                self.storage_client = "local"
            
            self.status = PublisherStatus.CONNECTED
            self.logger.info(f"Successfully connected to file storage: {self.name}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to connect to file storage {self.name}: {str(e)}")
            self.status = PublisherStatus.ERROR
            return False
    
    def disconnect(self) -> bool:
        """Close storage client"""
        self.storage_client = None
        self.status = PublisherStatus.DISCONNECTED
        return True
    
    def test_connection(self) -> bool:
        """Test storage connection"""
        return self.status == PublisherStatus.CONNECTED
    
    def write(self, records: List[Dict[str, Any]], **kwargs) -> int:
        """Write records to file"""
        if self.status != PublisherStatus.CONNECTED:
            raise RuntimeError("Not connected to storage. Call connect() first.")
        
        if not records:
            return 0
        
        self.metrics.start()
        
        try:
            self.logger.info(f"Writing {len(records)} records to: {self.file_path}")
            
            df = pd.DataFrame(records)
            
            if self.file_format == "csv":
                self._write_csv(df)
            elif self.file_format == "json":
                self._write_json(df)
            elif self.file_format == "parquet":
                self._write_parquet(df)
            else:
                raise ValueError(f"Unsupported file format: {self.file_format}")
            
            self.metrics.records_written += len(records)
            self.metrics.end()
            
            self.logger.info(f"Successfully wrote {len(records)} records to {self.file_path}")
            return len(records)
            
        except Exception as e:
            self.metrics.errors += 1
            self.metrics.end()
            self.logger.error(f"Error writing to file {self.name}: {str(e)}")
            raise
    
    def _write_csv(self, df: pd.DataFrame):
        """Write CSV file"""
        csv_options = {"index": False, **self.write_options}
        
        if self.storage_type == "local":
            df.to_csv(self.file_path, mode='a' if self.mode == 'append' else 'w', **csv_options)
        else:
            buffer = io.StringIO()
            df.to_csv(buffer, **csv_options)
            self._upload_buffer(buffer.getvalue().encode())
    
    def _write_json(self, df: pd.DataFrame):
        """Write JSON file"""
        json_options = {"orient": "records", "lines": True, **self.write_options}
        
        if self.storage_type == "local":
            mode = 'a' if self.mode == 'append' else 'w'
            with open(self.file_path, mode) as f:
                f.write(df.to_json(**json_options))
        else:
            json_data = df.to_json(**json_options)
            self._upload_buffer(json_data.encode())
    
    def _write_parquet(self, df: pd.DataFrame):
        """Write Parquet file"""
        parquet_options = {"index": False, **self.write_options}
        
        if self.storage_type == "local":
            df.to_parquet(self.file_path, **parquet_options)
        else:
            buffer = io.BytesIO()
            df.to_parquet(buffer, **parquet_options)
            buffer.seek(0)
            self._upload_buffer(buffer.getvalue())
    
    def _upload_buffer(self, data: bytes):
        """Upload buffer to cloud storage"""
        if self.storage_type == "s3":
            bucket, key = self._parse_s3_path(self.file_path)
            self.storage_client.put_object(Bucket=bucket, Key=key, Body=data)
        elif self.storage_type == "azure":
            container, blob = self._parse_azure_path(self.file_path)
            blob_client = self.storage_client.get_blob_client(container=container, blob=blob)
            blob_client.upload_blob(data, overwrite=True)
        elif self.storage_type == "gcs":
            bucket_name, blob_name = self._parse_gcs_path(self.file_path)
            bucket = self.storage_client.bucket(bucket_name)
            blob = bucket.blob(blob_name)
            blob.upload_from_string(data)
    
    @staticmethod
    def _parse_s3_path(path: str) -> tuple:
        """Parse S3 path"""
        path = path.replace("s3://", "")
        parts = path.split("/", 1)
        return parts[0], parts[1] if len(parts) > 1 else ""
    
    @staticmethod
    def _parse_azure_path(path: str) -> tuple:
        """Parse Azure path"""
        if path.startswith("azure://"):
            path = path.replace("azure://", "")
            parts = path.split("/", 1)
            return parts[0], parts[1] if len(parts) > 1 else ""
        else:
            parts = path.split("/")
            container = parts[3] if len(parts) > 3 else ""
            blob = "/".join(parts[4:]) if len(parts) > 4 else ""
            return container, blob
    
    @staticmethod
    def _parse_gcs_path(path: str) -> tuple:
        """Parse GCS path"""
        path = path.replace("gs://", "").replace("gcs://", "")
        parts = path.split("/", 1)
        return parts[0], parts[1] if len(parts) > 1 else ""
