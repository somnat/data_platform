"""
Validators Module

Data quality and schema validation framework.
"""

from typing import Any, Dict, List, Optional, Callable
import logging
from datetime import datetime

logger = logging.getLogger(__name__)


class BaseValidator:
    """Base class for all validators"""
    
    def __init__(self, name: Optional[str] = None, fail_on_error: bool = False):
        """
        Initialize validator.
        
        Args:
            name: Validator name
            fail_on_error: Whether to raise exception on validation failure
        """
        self.name = name or self.__class__.__name__
        self.fail_on_error = fail_on_error
        self.logger = logging.getLogger(f"{__name__}.{self.name}")
    
    def validate(self, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Validate records.
        
        Args:
            records: Input records
        
        Returns:
            Validation result dictionary
        """
        raise NotImplementedError("Subclasses must implement validate()")


class SchemaValidator(BaseValidator):
    """Validate records conform to a schema"""
    
    def __init__(self, schema: Dict[str, type], **kwargs):
        """
        Initialize schema validator.
        
        Args:
            schema: Dictionary mapping column names to expected types
        """
        super().__init__(**kwargs)
        self.schema = schema
    
    def validate(self, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Validate schema"""
        valid_records = []
        invalid_records = []
        errors = []
        
        for i, record in enumerate(records):
            is_valid = True
            record_errors = []
            
            # Check all schema columns are present
            for column, expected_type in self.schema.items():
                if column not in record:
                    is_valid = False
                    record_errors.append(f"Missing column: {column}")
                elif not isinstance(record[column], expected_type) and record[column] is not None:
                    is_valid = False
                    record_errors.append(
                        f"Type mismatch for {column}: expected {expected_type.__name__}, "
                        f"got {type(record[column]).__name__}"
                    )
            
            if is_valid:
                valid_records.append(record)
            else:
                invalid_records.append(record)
                errors.extend(record_errors)
        
        result = {
            "valid": len(invalid_records) == 0,
            "valid_count": len(valid_records),
            "invalid_count": len(invalid_records),
            "valid_records": valid_records,
            "invalid_records": invalid_records,
            "errors": errors
        }
        
        if not result["valid"] and self.fail_on_error:
            raise ValueError(f"Schema validation failed: {errors}")
        
        return result


class NullCheckValidator(BaseValidator):
    """Check for null values in specified columns"""
    
    def __init__(self, columns: List[str], **kwargs):
        """
        Initialize null check validator.
        
        Args:
            columns: Columns that should not be null
        """
        super().__init__(**kwargs)
        self.columns = columns
    
    def validate(self, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Validate null constraints"""
        valid_records = []
        invalid_records = []
        errors = []
        
        for record in records:
            is_valid = True
            
            for column in self.columns:
                if column in record and record[column] is None:
                    is_valid = False
                    errors.append(f"Null value in column: {column}")
            
            if is_valid:
                valid_records.append(record)
            else:
                invalid_records.append(record)
        
        result = {
            "valid": len(invalid_records) == 0,
            "valid_count": len(valid_records),
            "invalid_count": len(invalid_records),
            "valid_records": valid_records,
           "invalid_records": invalid_records,
            "errors": errors
        }
        
        if not result["valid"] and self.fail_on_error:
            raise ValueError(f"Null check validation failed: {errors}")
        
        return result


class RangeValidator(BaseValidator):
    """Validate values are within specified ranges"""
    
    def __init__(self, ranges: Dict[str, tuple], **kwargs):
        """
        Initialize range validator.
        
        Args:
            ranges: Dictionary mapping columns to (min, max) tuples
        """
        super().__init__(**kwargs)
        self.ranges = ranges
    
    def validate(self, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Validate ranges"""
        valid_records = []
        invalid_records = []
        errors = []
        
        for record in records:
            is_valid = True
            
            for column, (min_val, max_val) in self.ranges.items():
                if column in record and record[column] is not None:
                    value = record[column]
                    if not (min_val <= value <= max_val):
                        is_valid = False
                        errors.append(
                            f"Value out of range for {column}: {value} not in [{min_val}, {max_val}]"
                        )
            
            if is_valid:
                valid_records.append(record)
            else:
                invalid_records.append(record)
        
        result = {
            "valid": len(invalid_records) == 0,
            "valid_count": len(valid_records),
            "invalid_count": len(invalid_records),
            "valid_records": valid_records,
            "invalid_records": invalid_records,
            "errors": errors
        }
        
        if not result["valid"] and self.fail_on_error:
            raise ValueError(f"Range validation failed: {errors}")
        
        return result


class CustomValidator(BaseValidator):
    """Custom validation using user-defined function"""
    
    def __init__(self, validation_function: Callable[[Dict[str, Any]], bool], **kwargs):
        """
        Initialize custom validator.
        
        Args:
            validation_function: Function that returns True if record is valid
        """
        super().__init__(**kwargs)
        self.validation_function = validation_function
    
    def validate(self, records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Apply custom validation"""
        valid_records = []
        invalid_records = []
        errors = []
        
        for record in records:
            try:
                if self.validation_function(record):
                    valid_records.append(record)
                else:
                    invalid_records.append(record)
                    errors.append("Custom validation failed for record")
            except Exception as e:
                invalid_records.append(record)
                errors.append(f"Validation error: {str(e)}")
        
        result = {
            "valid": len(invalid_records) == 0,
            "valid_count": len(valid_records),
            "invalid_count": len(invalid_records),
            "valid_records": valid_records,
            "invalid_records": invalid_records,
            "errors": errors
        }
        
        if not result["valid"] and self.fail_on_error:
            raise ValueError(f"Custom validation failed: {errors}")
        
        return result
