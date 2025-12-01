"""
Pipeline Module

Core pipeline orchestration with DAG-based workflow management.
Handles data flow from upstream connectors through transformations to downstream publishers.
"""

from typing import Any, Dict, List, Optional
from datetime import datetime
from enum import Enum
import logging
import uuid

logger = logging.getLogger(__name__)


class PipelineStatus(Enum):
    """Pipeline execution status"""
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


class PipelineMetrics:
    """Metrics for pipeline execution"""
    
    def __init__(self):
        self.records_processed = 0
        self.records_failed = 0
        self.bytes_processed = 0
        self.start_time: Optional[datetime] = None
        self.end_time: Optional[datetime] = None
        self.step_metrics: Dict[str, Dict[str, Any]] = {}
    
    def start(self):
        """Start timing the pipeline"""
        self.start_time = datetime.utcnow()
    
    def end(self):
        """End timing the pipeline"""
        self.end_time = datetime.utcnow()
    
    def duration(self) -> Optional[float]:
        """Get pipeline duration in seconds"""
        if self.start_time and self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert metrics to dictionary"""
        return {
            "records_processed": self.records_processed,
            "records_failed": self.records_failed,
            "bytes_processed": self.bytes_processed,
            "duration_seconds": self.duration(),
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "step_metrics": self.step_metrics,
        }


class Pipeline:
    """
    Data pipeline for orchestrating data flow.
    
    A pipeline consists of:
    - Source: Upstream connector
    - Transformers: List of data transformations
    - Validators: Data quality checks
    - Destination: Downstream publisher
    """
    
    def __init__(
        self,
        name: str,
        description: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None
    ):
        """
        Initialize pipeline.
        
        Args:
            name: Pipeline name
            description: Pipeline description
            config: Pipeline configuration
        """
        self.pipeline_id = str(uuid.uuid4())
        self.name = name
        self.description = description or ""
        self.config = config or {}
        
        self.source = None
        self.transformers: List[Any] = []
        self.validators: List[Any] = []
        self.destinations: List[Any] = []
        
        self.status = PipelineStatus.PENDING
        self.metrics = PipelineMetrics()
        self.errors: List[Dict[str, Any]] = []
        
        self.logger = logging.getLogger(f"{__name__}.{name}")
    
    def add_source(self, connector):
        """
        Add upstream connector as data source.
        
        Args:
            connector: Upstream connector instance
        """
        self.source = connector
        self.logger.info(f"Added source: {connector.name}")
    
    def add_transformer(self, transformer):
        """
        Add data transformer to pipeline.
        
        Args:
            transformer: Transformer instance
        """
        self.transformers.append(transformer)
        self.logger.info(f"Added transformer: {transformer.__class__.__name__}")
    
    def add_validator(self, validator):
        """
        Add data validator to pipeline.
        
        Args:
            validator: Validator instance
        """
        self.validators.append(validator)
        self.logger.info(f"Added validator: {validator.__class__.__name__}")
    
    def add_destination(self, publisher):
        """
        Add downstream publisher as destination.
        
        Args:
            publisher: Downstream publisher instance
        """
        self.destinations.append(publisher)
        self.logger.info(f"Added destination: {publisher.name}")
    
    def execute(self, batch_size: int = 1000, **kwargs) -> Dict[str, Any]:
        """
        Execute the pipeline.
        
        Args:
            batch_size: Number of records to process per batch
            **kwargs: Additional execution parameters
        
        Returns:
            Execution result dictionary
        """
        if not self.source:
            raise ValueError("Pipeline must have a source connector")
        
        if not self.destinations:
            raise ValueError("Pipeline must have at least one destination")
        
        self.logger.info(f"Starting pipeline execution: {self.name}")
        self.status = PipelineStatus.RUNNING
        self.metrics.start()
        
        try:
            # Connect source
            self.logger.info("Connecting to source...")
            if not self.source.connect():
                raise RuntimeError(f"Failed to connect to source: {self.source.name}")
            
            # Connect destinations
            for dest in self.destinations:
                self.logger.info(f"Connecting to destination: {dest.name}")
                if not dest.connect():
                    raise RuntimeError(f"Failed to connect to destination: {dest.name}")
            
            # Process data in batches
            batch_count = 0
            for batch in self.source.read(batch_size=batch_size, **kwargs):
                batch_count += 1
                self.logger.info(f"Processing batch {batch_count} with {len(batch)} records")
                
                try:
                    # Apply transformations
                    transformed_batch = self._apply_transformations(batch)
                    
                    # Apply validations
                    validated_batch = self._apply_validations(transformed_batch)
                    
                    # Write to destinations
                    self._write_to_destinations(validated_batch)
                    
                    self.metrics.records_processed += len(validated_batch)
                    
                except Exception as e:
                    self.logger.error(f"Error processing batch {batch_count}: {str(e)}")
                    self.metrics.records_failed += len(batch)
                    self.errors.append({
                        "batch": batch_count,
                        "error": str(e),
                        "timestamp": datetime.utcnow().isoformat()
                    })
                    
                    # Fail fast or continue based on config
                    if self.config.get("fail_fast", False):
                        raise
            
            # Disconnect all connections
            self.source.disconnect()
            for dest in self.destinations:
                dest.disconnect()
            
            self.status = PipelineStatus.SUCCESS
            self.metrics.end()
            
            result = {
                "pipeline_id": self.pipeline_id,
                "pipeline_name": self.name,
                "status": self.status.value,
                "metrics": self.metrics.to_dict(),
                "errors": self.errors
            }
            
            self.logger.info(
                f"Pipeline execution completed. "
                f"Status: {self.status.value}, "
                f"Records: {self.metrics.records_processed}, "
                f"Duration: {self.metrics.duration():.2f}s"
            )
            
            return result
            
        except Exception as e:
            self.status = PipelineStatus.FAILED
            self.metrics.end()
            self.logger.error(f"Pipeline execution failed: {str(e)}")
            
            # Cleanup connections
            try:
                if self.source:
                    self.source.disconnect()
                for dest in self.destinations:
                    dest.disconnect()
            except Exception:
                pass
            
            return {
                "pipeline_id": self.pipeline_id,
                "pipeline_name": self.name,
                "status": self.status.value,
                "metrics": self.metrics.to_dict(),
                "error": str(e),
                "errors": self.errors
            }
    
    def _apply_transformations(self, batch: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Apply all transformations to the batch.
        
        Args:
            batch: Input batch of records
        
        Returns:
            Transformed batch
        """
        result = batch
        
        for i, transformer in enumerate(self.transformers):
            step_name = f"transformer_{i}_{transformer.__class__.__name__}"
            self.logger.debug(f"Applying {step_name}")
            
            try:
                result = transformer.transform(result)
                self.metrics.step_metrics[step_name] = {
                    "input_count": len(batch),
                    "output_count": len(result),
                    "status": "success"
                }
            except Exception as e:
                self.logger.error(f"Transformation failed at {step_name}: {str(e)}")
                self.metrics.step_metrics[step_name] = {
                    "status": "failed",
                    "error": str(e)
                }
                raise
        
        return result
    
    def _apply_validations(self, batch: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Apply all validations to the batch.
        
        Args:
            batch: Input batch of records
        
        Returns:
            Validated batch
        """
        result = batch
        
        for i, validator in enumerate(self.validators):
            step_name = f"validator_{i}_{validator.__class__.__name__}"
            self.logger.debug(f"Applying {step_name}")
            
            try:
                validation_result = validator.validate(result)
                
                if not validation_result["valid"]:
                    self.logger.warning(
                        f"Validation warning at {step_name}: "
                        f"{validation_result.get('message', 'Unknown issue')}"
                    )
                
                self.metrics.step_metrics[step_name] = validation_result
                
                # Filter out invalid records if configured
                if self.config.get("filter_invalid", False):
                    result = validation_result.get("valid_records", result)
                    
            except Exception as e:
                self.logger.error(f"Validation failed at {step_name}: {str(e)}")
                self.metrics.step_metrics[step_name] = {
                    "status": "failed",
                    "error": str(e)
                }
                raise
        
        return result
    
    def _write_to_destinations(self, batch: List[Dict[str, Any]]):
        """
        Write batch to all destinations.
        
        Args:
            batch: Batch of records to write
        """
        for i, destination in enumerate(self.destinations):
            step_name = f"destination_{i}_{destination.name}"
            self.logger.debug(f"Writing to {step_name}")
            
            try:
                destination.write(batch)
                self.metrics.step_metrics[step_name] = {
                    "records_written": len(batch),
                    "status": "success"
                }
            except Exception as e:
                self.logger.error(f"Failed to write to {step_name}: {str(e)}")
                self.metrics.step_metrics[step_name] = {
                    "status": "failed",
                    "error": str(e)
                }
                raise
    
    def get_metadata(self) -> Dict[str, Any]:
        """
        Get pipeline metadata.
        
        Returns:
            Dictionary containing pipeline metadata
        """
        return {
            "pipeline_id": self.pipeline_id,
            "name": self.name,
            "description": self.description,
            "status": self.status.value,
            "source": self.source.get_metadata() if self.source else None,
            "transformers": [t.__class__.__name__ for t in self.transformers],
            "validators": [v.__class__.__name__ for v in self.validators],
            "destinations": [d.get_metadata() for d in self.destinations],
            "metrics": self.metrics.to_dict(),
            "config": self.config,
        }
    
    def __repr__(self) -> str:
        """String representation of the pipeline"""
        return (
            f"Pipeline(name='{self.name}', "
            f"status='{self.status.value}', "
            f"transformers={len(self.transformers)}, "
            f"validators={len(self.validators)}, "
            f"destinations={len(self.destinations)})"
        )
