# Exo-Gravity Data Platform - Quick Start Guide

This guide will help you get started with the Exo-Gravity data platform in minutes.

## Prerequisites

- Python 3.9 or higher
- Docker and Docker Compose (for local development)
- Access to data sources (databases, APIs, files, etc.)

## Installation

### Option 1: Install from Source

```bash
# Clone the repository
cd exo-gravity

# Create a virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Install the package
pip install -e .
```

### Option 2: Install as Package

```bash
pip install exo-gravity
```

## Configuration

1. Copy the example environment file:
```bash
cp .env.example .env
```

2. Edit `.env` and configure your credentials and settings

3. Update `config/config.yaml` with your specific configuration

## Your First Pipeline

### 1. Import the SDK

```python
from src.sdk.python_sdk import ExoGravityClient
```

### 2. Initialize the Client

```python
# With config file
client = ExoGravityClient(config_path="config/config.yaml")

# Or with direct config
client = ExoGravityClient(config={
    "storage": {"default": "local"},
    "logging": {"level": "INFO"}
})
```

### 3. Create a Pipeline

```python
# Create a new pipeline
pipeline = client.create_pipeline(
    name="my_first_pipeline",
    description="Extract, transform, and load customer data"
)
```

### 4. Add a Data Source

#### Example: Database Source
```python
db_source = client.create_database_connector(
    name="customers",
    connection_string="postgresql://user:pass@localhost/mydb",
    query="SELECT * FROM customers WHERE created_at > '2024-01-01'"
)
pipeline.add_source(db_source)
```

#### Example: File Source
```python
file_source = client.create_file_connector(
    name="customer_file",
    file_path="/data/customers.csv",
    file_format="csv",
    storage_type="local"
)
pipeline.add_source(file_source)
```

#### Example: API Source
```python
api_source = client.create_api_connector(
    name="customer_api",
    base_url="https://api.example.com",
    endpoint="/customers",
    auth_type="bearer",
    auth_config={"token": "your-api-token"},
    pagination_type="offset"
)
pipeline.add_source(api_source)
```

### 5. Add Transformations

```python
# Filter records
filter = client.create_filter_transformer(
    condition_expr="age >= 18 and country == 'US'"
)
pipeline.add_transformer(filter)

# Select specific columns
select = client.create_select_transformer(
    columns=["customer_id", "name", "email", "revenue"]
)
pipeline.add_transformer(select)

# Aggregate data
aggregate = client.create_aggregate_transformer(
    group_by=["country"],
    aggregations={"revenue": "sum", "customer_id": "count"}
)
pipeline.add_transformer(aggregate)
```

### 6. Add Data Quality Checks

```python
# Schema validation
schema_validator = client.create_schema_validator(
    schema={
        "customer_id": int,
        "name": str,
        "email": str,
        "revenue": float
    }
)
pipeline.add_validator(schema_validator)

# Null check
null_validator = client.create_null_check_validator(
    columns=["customer_id", "email"]
)
pipeline.add_validator(null_validator)
```

### 7. Add a Destination

```python
# Write to file
file_dest = client.create_file_publisher(
    name="output",
    file_path="/data/output/customers_processed.parquet",
    file_format="parquet",
    storage_type="local"
)
pipeline.add_destination(file_dest)

# For cloud storage (S3 example)
s3_dest = client.create_file_publisher(
    name="s3_output",
    file_path="s3://my-bucket/output/customers.parquet",
    file_format="parquet",
    storage_type="s3"
)
pipeline.add_destination(s3_dest)
```

### 8. Execute the Pipeline

```python
# Execute
result = pipeline.execute(batch_size=1000)

# Check results
print(f"Status: {result['status']}")
print(f"Records processed: {result['metrics']['records_processed']}")
print(f"Duration: {result['metrics']['duration_seconds']:.2f}s")
```

## Running with Docker

### Start All Services

```bash
# Start infrastructure (databases, kafka, etc.)
docker-compose up -d

# Check status
docker-compose ps

# View logs
docker-compose logs -f api
```

### Stop Services

```bash
docker-compose down
```

## Complete Example

See `examples/example_pipeline.py` for a complete working example.

## Common Use Cases

### 1. Database to Data Lake
```python
pipeline = client.create_pipeline("db_to_lake")

# Source: PostgreSQL
source = client.create_database_connector(
    name="postgres",
    connection_string="postgresql://...",
    table="transactions"
)
pipeline.add_source(source)

# Transform: Select and filter
pipeline.add_transformer(
    client.create_select_transformer(columns=["id", "amount", "date"])
)
pipeline.add_transformer(
    client.create_filter_transformer(condition_expr="amount > 100")
)

# Destination: S3 Parquet
dest = client.create_file_publisher(
    name="s3",
    file_path="s3://data-lake/transactions.parquet",
    file_format="parquet",
    storage_type="s3"
)
pipeline.add_destination(dest)

pipeline.execute()
```

### 2. API to Database
```python
pipeline = client.create_pipeline("api_to_db")

# Source: REST API
source = client.create_api_connector(
    name="api",
    base_url="https://api.example.com",
    endpoint="/data"
)
pipeline.add_source(source)

# Note: Database publisher implementation would go here
# Similar to file publisher but writes to database

pipeline.execute()
```

### 3. Stream Processing
```python
pipeline = client.create_pipeline("stream_processing")

# Source: Kafka
source = client.create_stream_connector(
    name="kafka",
    stream_type="kafka",
    topic="events"
)
pipeline.add_source(source)

# Transform and write
pipeline.add_transformer(transform)
pipeline.add_destination(destination)

pipeline.execute(max_messages=10000)
```

## Next Steps

- Read the [Architecture Documentation](architecture.md)
- Explore the [API Reference](api_reference.md)
- Check out more [Examples](../examples/)
- Learn about [Data Quality Validation](validation.md)
- Set up [Monitoring and Alerting](monitoring.md)

## Troubleshooting

### Connection Issues
- Check your credentials in `.env` file
- Verify network connectivity to data sources
- Review logs in `logs/exo-gravity.log`

### Performance Issues
- Adjust `batch_size` parameter
- Use appropriate indexes on source databases
- Consider using Parquet format for large datasets

### Data Quality Issues
- Add validators to catch problems early
- Use `fail_fast=True` in pipeline config to stop on first error
- Check validation metrics in pipeline results

## Getting Help

- GitHub Issues: [link]
- Documentation: [link]
- Community Forum: [link]
- Email Support: data-platform@example.com
