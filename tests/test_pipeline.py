"""
Test Suite for Pipeline Processing
"""

import pytest
from unittest.mock import Mock, MagicMock
from src.processing.pipeline import Pipeline
from src.processing.transformers import FilterTransformer, SelectTransformer, AggregateTransformer
from src.processing.validators import SchemaValidator, NullCheckValidator


class TestPipeline:
    """Test cases for Pipeline"""
    
    def test_initialization(self):
        """Test pipeline initialization"""
        pipeline = Pipeline(name="test_pipeline", description="Test pipeline")
        
        assert pipeline.name == "test_pipeline"
        assert pipeline.description == "Test pipeline"
        assert pipeline.status.value == "pending"
        assert len(pipeline.transformers) == 0
    
    def test_add_source(self):
        """Test adding source connector"""
        pipeline = Pipeline(name="test")
        source = Mock()
        source.name = "test_source"
        
        pipeline.add_source(source)
        
        assert pipeline.source == source
    
    def test_add_transformer(self):
        """Test adding transformer"""
        pipeline = Pipeline(name="test")
        transformer = FilterTransformer(condition_expr="age > 18")
        
        pipeline.add_transformer(transformer)
        
        assert len(pipeline.transformers) == 1
        assert pipeline.transformers[0] == transformer
    
    def test_add_validator(self):
        """Test adding validator"""
        pipeline = Pipeline(name="test")
        validator = NullCheckValidator(columns=["id", "name"])
        
        pipeline.add_validator(validator)
        
        assert len(pipeline.validators) == 1
    
    def test_add_destination(self):
        """Test adding destination"""
        pipeline = Pipeline(name="test")
        destination = Mock()
        destination.name = "test_dest"
        
        pipeline.add_destination(destination)
        
        assert len(pipeline.destinations) == 1


class TestTransformers:
    """Test cases for Transformers"""
    
    def test_filter_transformer(self):
        """Test filter transformer"""
        records = [
            {"name": "Alice", "age": 25},
            {"name": "Bob", "age": 17},
            {"name": "Charlie", "age": 30}
        ]
        
        transformer = FilterTransformer(condition_expr="age >= 18")
        result = transformer.transform(records)
        
        assert len(result) == 2
        assert result[0]["name"] == "Alice"
        assert result[1]["name"] == "Charlie"
    
    def test_select_transformer(self):
        """Test select transformer"""
        records = [
            {"id": 1, "name": "Alice", "age": 25, "city": "NYC"},
            {"id": 2, "name": "Bob", "age": 30, "city": "LA"}
        ]
        
        transformer = SelectTransformer(columns=["id", "name"])
        result = transformer.transform(records)
        
        assert len(result) == 2
        assert list(result[0].keys()) == ["id", "name"]
        assert "age" not in result[0]
    
    def test_aggregate_transformer(self):
        """Test aggregate transformer"""
        records = [
            {"country": "US", "revenue": 100, "customer_id": 1},
            {"country": "US", "revenue": 200, "customer_id": 2},
            {"country": "UK", "revenue": 150, "customer_id": 3}
        ]
        
        transformer = AggregateTransformer(
            group_by=["country"],
            aggregations={"revenue": "sum", "customer_id": "count"}
        )
        result = transformer.transform(records)
        
        assert len(result) == 2
        # Find US record
        us_record = next(r for r in result if r["country"] == "US")
        assert us_record["revenue"] == 300
        assert us_record["customer_id"] == 2


class TestValidators:
    """Test cases for Validators"""
    
    def test_schema_validator_valid(self):
        """Test schema validator with valid records"""
        records = [
            {"id": 1, "name": "Alice", "age": 25},
            {"id": 2, "name": "Bob", "age": 30}
        ]
        
        validator = SchemaValidator(schema={"id": int, "name": str, "age": int})
        result = validator.validate(records)
        
        assert result["valid"] is True
        assert result["valid_count"] == 2
        assert result["invalid_count"] == 0
    
    def test_schema_validator_invalid(self):
        """Test schema validator with invalid records"""
        records = [
            {"id": 1, "name": "Alice", "age": "25"},  # age should be int
            {"id": 2, "name": "Bob", "age": 30}
        ]
        
        validator = SchemaValidator(schema={"id": int, "name": str, "age": int})
        result = validator.validate(records)
        
        assert result["valid"] is False
        assert result["valid_count"] == 1
        assert result["invalid_count"] == 1
    
    def test_null_check_validator(self):
        """Test null check validator"""
        records = [
            {"id": 1, "name": "Alice"},
            {"id": 2, "name": None},  # null name
            {"id": 3, "name": "Charlie"}
        ]
        
        validator = NullCheckValidator(columns=["name"])
        result = validator.validate(records)
        
        assert result["valid"] is False
        assert result["valid_count"] == 2
        assert result["invalid_count"] == 1


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
