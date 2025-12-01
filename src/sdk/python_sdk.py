"""
Python SDK for Exo-Gravity Data Platform

Self-serve SDK for data scientists to interact with the platform programmatically.
"""

from typing import Any, Dict, List, Optional
import logging
from pathlib import Path
import yaml

from ..processing.pipeline import Pipeline
from ..connectors.upstream.database_connector import DatabaseConnector
from ..connectors.upstream.api_connector import APIConnector
from ..connectors.upstream.file_connector import FileConnector
from ..connectors.upstream.stream_connector import StreamConnector
from ..connectors.downstream.file_publisher import FilePublisher
from ..processing.transformers import *
from ..processing.validators import *

logger = logging.getLogger(__name__)


class ExoGravityClient:
    """
    Main client for interacting with Exo-Gravity platform.
    
    Provides high-level API for creating and managing data pipelines.
    """
    
    def __init__(self, config_path: Optional[str] = None, config: Optional[Dict[str, Any]] = None):
        """
        Initialize Exo-Gravity client.
        
        Args:
            config_path: Path to configuration YAML file
            config: Configuration dictionary (overrides config_path)
        """
        self.config = self._load_config(config_path) if config_path else (config or {})
        self.pipelines: Dict[str, Pipeline] = {}
        self.logger = logging.getLogger(__name__)
        
        # Configure logging
        logging.basicConfig(
            level=self.config.get("logging", {}).get("level", "INFO"),
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
    
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from YAML file"""
        with open(config_path, 'r') as f:
            return yaml.safe_load(f)
    
    def create_pipeline(
        self,
        name: str,
        description: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None
    ) -> Pipeline:
        """
        Create a new data pipeline.
        
        Args:
            name: Pipeline name
            description: Pipeline description
            config: Pipeline configuration
        
        Returns:
            Pipeline instance
        """
        pipeline = Pipeline(name=name, description=description, config=config)
        self.pipelines[name] = pipeline
        self.logger.info(f"Created pipeline: {name}")
        return pipeline
    
    def get_pipeline(self, name: str) -> Optional[Pipeline]:
        """Get pipeline by name"""
        return self.pipelines.get(name)
    
    def list_pipelines(self) -> List[str]:
        """List all pipeline names"""
        return list(self.pipelines.keys())
    
    def delete_pipeline(self, name: str) -> bool:
        """Delete a pipeline"""
        if name in self.pipelines:
            del self.pipelines[name]
            self.logger.info(f"Deleted pipeline: {name}")
            return True
        return False
    
    # Connector factory methods
    
    def create_database_connector(
        self,
        name: str,
        connection_string: str,
        query: Optional[str] = None,
        table: Optional[str] = None,
        **kwargs
    ) -> DatabaseConnector:
        """Create a database connector"""
        return DatabaseConnector(
            name=name,
            connection_string=connection_string,
            query=query,
            table=table,
            **kwargs
        )
    
    def create_api_connector(
        self,
        name: str,
        base_url: str,
        endpoint: str,
        **kwargs
    ) -> APIConnector:
        """Create an API connector"""
        return APIConnector(
            name=name,
            base_url=base_url,
            endpoint=endpoint,
            **kwargs
        )
    
    def create_file_connector(
        self,
        name: str,
        file_path: str,
        file_format: str = "csv",
        storage_type: str = "local",
        **kwargs
    ) -> FileConnector:
        """Create a file connector"""
        storage_config = self.config.get("storage", {}).get(storage_type, {})
        return FileConnector(
            name=name,
            file_path=file_path,
            file_format=file_format,
            storage_type=storage_type,
            storage_config=storage_config,
            **kwargs
        )
    
    def create_stream_connector(
        self,
        name: str,
        stream_type: str,
        topic: Optional[str] = None,
        queue: Optional[str] = None,
        **kwargs
    ) -> StreamConnector:
        """Create a stream connector"""
        stream_config = self.config.get("streaming", {}).get(stream_type, {})
        return StreamConnector(
            name=name,
            stream_type=stream_type,
            stream_config=stream_config,
            topic=topic,
            queue=queue,
            **kwargs
        )
    
    def create_file_publisher(
        self,
        name: str,
        file_path: str,
        file_format: str = "csv",
        storage_type: str = "local",
        **kwargs
    ) -> FilePublisher:
        """Create a file publisher"""
        storage_config = self.config.get("storage", {}).get(storage_type, {})
        return FilePublisher(
            name=name,
            file_path=file_path,
            file_format=file_format,
            storage_type=storage_type,
            storage_config=storage_config,
            **kwargs
        )
    
    # Transformer factory methods
    
    def create_filter_transformer(self, condition=None, condition_expr: str = None) -> FilterTransformer:
        """Create a filter transformer"""
        return FilterTransformer(condition=condition, condition_expr=condition_expr)
    
    def create_select_transformer(self, columns: List[str]) -> SelectTransformer:
        """Create a select transformer"""
        return SelectTransformer(columns=columns)
    
    def create_aggregate_transformer(
        self,
        group_by: List[str],
        aggregations: Dict[str, str]
    ) -> AggregateTransformer:
        """Create an aggregate transformer"""
        return AggregateTransformer(group_by=group_by, aggregations=aggregations)
    
    # Validator factory methods
    
    def create_schema_validator(self, schema: Dict[str, type], **kwargs) -> SchemaValidator:
        """Create a schema validator"""
        return SchemaValidator(schema=schema, **kwargs)
    
    def create_null_check_validator(self, columns: List[str], **kwargs) -> NullCheckValidator:
        """Create a null check validator"""
        return NullCheckValidator(columns=columns, **kwargs)
    
    def __repr__(self) -> str:
        """String representation"""
        return f"ExoGravityClient(pipelines={len(self.pipelines)})"
