# Exo-Gravity Data Platform

A modern, self-serve data platform that enables seamless integration with upstream data sources and downstream analytics systems. Built for data scientists to independently manage data pipelines, transformations, and data serving.

## 🌟 Key Features

- **Upstream Connectors**: Ingest data from databases, APIs, file systems, and streaming sources
- **Downstream Publishers**: Serve data to analytical databases, APIs, file systems, and streams
- **Self-Serve Capabilities**: REST API, Python SDK, and CLI for programmatic access
- **Data Processing**: Transform, validate, and orchestrate data pipelines
- **Monitoring**: Built-in metrics, logging, and alerting
- **Metadata Management**: Track data lineage, schemas, and quality metrics

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Upstream Data Sources                       │
│   (Databases, APIs, File Systems, Streaming Services)          │
└───────────────────────────┬─────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Upstream Connectors                          │
│  Database │ API │ File │ Stream                                │
└───────────────────────────┬─────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Processing Layer                             │
│  Pipeline Orchestration │ Transformers │ Validators            │
└───────────────────────────┬─────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                      Storage Layer                              │
│  Data Lake │ Metadata Store │ Cache                           │
└───────────────────────────┬─────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Downstream Publishers                         │
│  Database │ API │ File │ Stream                                │
└───────────────────────────┬─────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────────┐
│                  Downstream Systems                             │
│   (Analytics, ML Models, Dashboards, Applications)             │
└─────────────────────────────────────────────────────────────────┘

         ┌──────────────────────────────────────┐
         │      Self-Serve Interface            │
         │  REST API │ Python SDK │ CLI        │
         └──────────────────────────────────────┘
```

## 🚀 Quick Start

### Installation

```bash
# Clone the repository
git clone <repository-url>
cd exo-gravity

# Install dependencies
pip install -r requirements.txt

# Or install as a package
pip install -e .
```

### Configuration

1. Copy the example environment file:
```bash
cp .env.example .env
```

2. Update the configuration in `config/config.yaml`:
```yaml
storage:
  type: "s3"  # or "local", "azure", "gcs"
  bucket: "your-data-bucket"
  
database:
  host: "localhost"
  port: 5432
  database: "exo_gravity"
```

### Running Your First Pipeline

```python
from src.sdk.python_sdk import ExoGravityClient
from src.connectors.upstream.database_connector import DatabaseConnector
from src.connectors.downstream.file_publisher import FilePublisher
from src.processing.pipeline import Pipeline
from src.processing.transformers import FilterTransformer, AggregateTransformer

# Initialize the client
client = ExoGravityClient(config_path="config/config.yaml")

# Create a pipeline
pipeline = client.create_pipeline(name="customer_analytics")

# Add upstream connector
db_connector = DatabaseConnector(
    connection_string="postgresql://user:pass@localhost/db",
    query="SELECT * FROM customers WHERE created_at > '2024-01-01'"
)
pipeline.add_source(db_connector)

# Add transformations
pipeline.add_transformer(FilterTransformer(condition="age > 18"))
pipeline.add_transformer(AggregateTransformer(
    group_by=["country"],
    aggregations={"revenue": "sum", "customer_id": "count"}
))

# Add downstream publisher
file_publisher = FilePublisher(
    path="s3://my-bucket/analytics/customers.parquet",
    format="parquet"
)
pipeline.add_destination(file_publisher)

# Execute the pipeline
result = pipeline.execute()
print(f"Pipeline completed. Processed {result.records_processed} records")
```

## 📚 Documentation

- [Quickstart Guide](docs/quickstart.md)
- [Architecture Details](docs/architecture.md)
- [API Reference](docs/api_reference.md)
- [Examples](examples/)

## 🔧 Available Connectors

### Upstream Connectors
- **Databases**: PostgreSQL, MySQL, SQL Server, Oracle, MongoDB
- **APIs**: REST APIs with OAuth, API Key, and Basic Auth
- **File Systems**: Local, S3, Azure Blob, Google Cloud Storage
- **Streaming**: Kafka, RabbitMQ, AWS Kinesis, Azure Event Hubs

### Downstream Publishers
- **Analytical Databases**: Redshift, BigQuery, Snowflake, Databricks
- **APIs**: REST API endpoints with configurable schemas
- **File Systems**: Export to Parquet, CSV, JSON, Avro
- **Streaming**: Kafka, RabbitMQ, Kinesis

## 🧪 Testing

```bash
# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ -v --cov=src --cov-report=html

# Run specific test categories
pytest tests/ -v -m integration
pytest tests/ -v -m unit
```

## 🐳 Docker Setup

```bash
# Start all services
docker-compose up -d

# Check status
docker-compose ps

# View logs
docker-compose logs -f

# Stop services
docker-compose down
```

## 📊 Monitoring

The platform includes built-in monitoring capabilities:

- **Metrics**: Prometheus-compatible metrics endpoint at `/metrics`
- **Logging**: Structured logging with configurable log levels
- **Alerting**: Configurable alerts for pipeline failures and data quality issues
- **Dashboard**: Grafana dashboards for visualization (see `monitoring/grafana/`)

## 🔒 Security

- API authentication using JWT tokens
- Role-based access control (RBAC)
- Credential encryption at rest
- Secure credential management using environment variables
- Audit logging for all operations

## 🤝 Contributing

Contributions are welcome! Please see our contributing guidelines.

## 📝 License

This project is licensed under the MIT License.

## 📧 Support

For support, please open an issue in the repository or contact the data platform team.
