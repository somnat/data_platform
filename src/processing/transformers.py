"""
Transformers Module

Data transformation utilities for pipeline processing.
Includes common transformations like filtering, mapping, aggregation, joins, etc.
"""

from typing import Any, Callable, Dict, List, Optional
import logging
from datetime import datetime
from collections import defaultdict

import pandas as pd

logger = logging.getLogger(__name__)


class BaseTransformer:
    """Base class for all transformers"""
    
    def __init__(self, name: Optional[str] = None):
        """
        Initialize transformer.
        
        Args:
            name: Transformer name
        """
        self.name = name or self.__class__.__name__
        self.logger = logging.getLogger(f"{__name__}.{self.name}")
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Transform records.
        
        Args:
            records: Input records
        
        Returns:
            Transformed records
        """
        raise NotImplementedError("Subclasses must implement transform()")


class FilterTransformer(BaseTransformer):
    """Filter records based on a condition"""
    
    def __init__(self, condition: Callable[[Dict[str, Any]], bool] = None, condition_expr: str = None):
        """
        Initialize filter transformer.
        
        Args:
            condition: Callable that returns True for records to keep
            condition_expr: String expression to evaluate (e.g., "age > 18")
        """
        super().__init__()
        self.condition = condition
        self.condition_expr = condition_expr
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Filter records based on condition"""
        if self.condition:
            return [r for r in records if self.condition(r)]
        elif self.condition_expr:
            # Evaluate expression for each record
            return [r for r in records if eval(self.condition_expr, {}, r)]
        else:
            return records


class MapTransformer(BaseTransformer):
    """Map/transform each record using a function"""
    
    def __init__(self, mapper: Callable[[Dict[str, Any]], Dict[str, Any]]):
        """
        Initialize map transformer.
        
        Args:
            mapper: Function to apply to each record
        """
        super().__init__()
        self.mapper = mapper
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Apply mapper function to each record"""
        return [self.mapper(r) for r in records]


class SelectTransformer(BaseTransformer):
    """Select specific columns from records"""
    
    def __init__(self, columns: List[str]):
        """
        Initialize select transformer.
        
        Args:
            columns: List of column names to select
        """
        super().__init__()
        self.columns = columns
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Select only specified columns"""
        return [{col: r.get(col) for col in self.columns} for r in records]


class RenameTransformer(BaseTransformer):
    """Rename columns in records"""
    
    def __init__(self, column_mapping: Dict[str, str]):
        """
        Initialize rename transformer.
        
        Args:
            column_mapping: Dictionary mapping old names to new names
        """
        super().__init__()
        self.column_mapping = column_mapping
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Rename columns based on mapping"""
        result = []
        for record in records:
            new_record = {}
            for key, value in record.items():
                new_key = self.column_mapping.get(key, key)
                new_record[new_key] = value
            result.append(new_record)
        return result


class AddColumnTransformer(BaseTransformer):
    """Add a new column with computed values"""
    
    def __init__(self, column_name: str, value_function: Callable[[Dict[str, Any]], Any]):
        """
        Initialize add column transformer.
        
        Args:
            column_name: Name of new column
            value_function: Function to compute column value from each record
        """
        super().__init__()
        self.column_name = column_name
        self.value_function = value_function
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Add new column to each record"""
        for record in records:
            record[self.column_name] = self.value_function(record)
        return records


class TypeConversionTransformer(BaseTransformer):
    """Convert column types"""
    
    def __init__(self, type_mapping: Dict[str, type]):
        """
        Initialize type conversion transformer.
        
        Args:
            type_mapping: Dictionary mapping column names to target types
        """
        super().__init__()
        self.type_mapping = type_mapping
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Convert column types"""
        for record in records:
            for column, target_type in self.type_mapping.items():
                if column in record and record[column] is not None:
                    try:
                        record[column] = target_type(record[column])
                    except (ValueError, TypeError) as e:
                        self.logger.warning(f"Failed to convert {column} to {target_type}: {e}")
        return records


class AggregateTransformer(BaseTransformer):
    """Aggregate records by group"""
    
    def __init__(
        self,
        group_by: List[str],
        aggregations: Dict[str, str]
    ):
        """
        Initialize aggregate transformer.
        
        Args:
            group_by: Columns to group by
            aggregations: Dictionary mapping columns to aggregation functions
                         (e.g., {"revenue": "sum", "customer_id": "count"})
        """
        super().__init__()
        self.group_by = group_by
        self.aggregations = aggregations
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Aggregate records using pandas"""
        if not records:
            return []
        
        df = pd.DataFrame(records)
        
        # Build aggregation dictionary
        agg_dict = {}
        for column, agg_func in self.aggregations.items():
            if column in df.columns:
                agg_dict[column] = agg_func
        
        # Group and aggregate
        grouped = df.groupby(self.group_by).agg(agg_dict).reset_index()
        
        return grouped.to_dict(orient="records")


class JoinTransformer(BaseTransformer):
    """Join records with another dataset"""
    
    def __init__(
        self,
        right_data: List[Dict[str, Any]],
        left_on: str,
        right_on: str,
        how: str = "inner"
    ):
        """
        Initialize join transformer.
        
        Args:
            right_data: Data to join with
            left_on: Column name in left data
            right_on: Column name in right data
            how: Join type ('inner', 'left', 'right', 'outer')
        """
        super().__init__()
        self.right_data = right_data
        self.left_on = left_on
        self.right_on = right_on
        self.how = how
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Join records using pandas"""
        if not records:
            return []
        
        left_df = pd.DataFrame(records)
        right_df = pd.DataFrame(self.right_data)
        
        joined = left_df.merge(
            right_df,
            left_on=self.left_on,
            right_on=self.right_on,
            how=self.how
        )
        
        return joined.to_dict(orient="records")


class DeduplicateTransformer(BaseTransformer):
    """Remove duplicate records"""
    
    def __init__(self, keys: Optional[List[str]] = None, keep: str = "first"):
        """
        Initialize deduplicate transformer.
        
        Args:
            keys: Columns to use for deduplication (None = all columns)
            keep: Which duplicates to keep ('first', 'last', False to drop all)
        """
        super().__init__()
        self.keys = keys
        self.keep = keep
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Remove duplicates using pandas"""
        if not records:
            return []
        
        df = pd.DataFrame(records)
        
        if self.keys:
            deduplicated = df.drop_duplicates(subset=self.keys, keep=self.keep)
        else:
            deduplicated = df.drop_duplicates(keep=self.keep)
        
        return deduplicated.to_dict(orient="records")


class SortTransformer(BaseTransformer):
    """Sort records"""
    
    def __init__(self, sort_by: List[str], ascending: bool = True):
        """
        Initialize sort transformer.
        
        Args:
            sort_by: Columns to sort by
            ascending: Sort order
        """
        super().__init__()
        self.sort_by = sort_by
        self.ascending = ascending
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Sort records using pandas"""
        if not records:
            return []
        
        df = pd.DataFrame(records)
        sorted_df = df.sort_values(by=self.sort_by, ascending=self.ascending)
        
        return sorted_df.to_dict(orient="records")


class FlattenTransformer(BaseTransformer):
    """Flatten nested dictionaries"""
    
    def __init__(self, separator: str = "_"):
        """
        Initialize flatten transformer.
        
        Args:
            separator: Separator for nested keys
        """
        super().__init__()
        self.separator = separator
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Flatten nested structures"""
        return [self._flatten_dict(r) for r in records]
    
    def _flatten_dict(self, d: Dict[str, Any], parent_key: str = "") -> Dict[str, Any]:
        """Recursively flatten a dictionary"""
        items = []
        for k, v in d.items():
            new_key = f"{parent_key}{self.separator}{k}" if parent_key else k
            if isinstance(v, dict):
                items.extend(self._flatten_dict(v, new_key).items())
            else:
                items.append((new_key, v))
        return dict(items)


class FillNullTransformer(BaseTransformer):
    """Fill null values"""
    
    def __init__(self, fill_values: Dict[str, Any]):
        """
        Initialize fill null transformer.
        
        Args:
            fill_values: Dictionary mapping columns to fill values
        """
        super().__init__()
        self.fill_values = fill_values
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Fill null values"""
        for record in records:
            for column, fill_value in self.fill_values.items():
                if column in record and record[column] is None:
                    record[column] = fill_value
        return records


class CustomTransformer(BaseTransformer):
    """Custom transformation using user-defined function"""
    
    def __init__(self, transform_function: Callable[[List[Dict[str, Any]]], List[Dict[str, Any]]]):
        """
        Initialize custom transformer.
        
        Args:
            transform_function: Function that transforms a batch of records
        """
        super().__init__()
        self.transform_function = transform_function
    
    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Apply custom transformation function"""
        return self.transform_function(records)
