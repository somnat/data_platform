"""
Example Data Pipeline

Demonstrates a complete data pipeline:
1. Read from a database
2. Apply transformations
3. Validate data quality
4. Write to a file
"""

from src.sdk.python_sdk import ExoGravityClient

def main():
    # Initialize the client
    client = ExoGravityClient(config_path="config/config.yaml")
    
    print("=" * 60)
    print("Exo-Gravity Data Platform - Example Pipeline")
    print("=" * 60)
    
    # Create a pipeline
    pipeline = client.create_pipeline(
        name="customer_analytics",
        description="Process customer data for analytics"
    )
    
    # Step 1: Add database source
    print("\n[1/5] Configuring data source...")
    db_connector = client.create_database_connector(
        name="customers_db",
        connection_string="postgresql://user:password@localhost:5432/ecommerce",
        query="""
            SELECT 
                customer_id,
                name,
                email,
                age,
                country,
                total_purchases,
                total_revenue,
                created_at
            FROM customers
            WHERE created_at >= '2024-01-01'
        """
    )
    pipeline.add_source(db_connector)
    print("   ✓ Added database source: customers_db")
    
    # Step 2: Add transformations
    print("\n[2/5] Configuring transformations...")
    
    # Filter adult customers only
    filter_transformer = client.create_filter_transformer(
        condition_expr="age >= 18"
    )
    pipeline.add_transformer(filter_transformer)
    print("   ✓ Added filter: age >= 18")
    
    # Select specific columns
    select_transformer = client.create_select_transformer(
        columns=["customer_id", "name", "country", "age", "total_revenue"]
    )
    pipeline.add_transformer(select_transformer)
    print("   ✓ Added column selection")
    
    # Aggregate by country
    aggregate_transformer = client.create_aggregate_transformer(
        group_by=["country"],
        aggregations={
            "total_revenue": "sum",
            "customer_id": "count",
            "age": "mean"
        }
    )
    pipeline.add_transformer(aggregate_transformer)
    print("   ✓ Added aggregation by country")
    
    # Step 3: Add data quality validators
    print("\n[3/5] Configuring data quality checks...")
    
    # Check for null values
    null_validator = client.create_null_check_validator(
        columns=["country", "total_revenue"]
    )
    pipeline.add_validator(null_validator)
    print("   ✓ Added null check validator")
    
    # Step 4: Add file destination
    print("\n[4/5] Configuring data destination...")
    file_publisher = client.create_file_publisher(
        name="analytics_output",
        file_path="s3://my-bucket/analytics/customer_summary.parquet",
        file_format="parquet",
        storage_type="s3"
    )
    pipeline.add_destination(file_publisher)
    print("   ✓ Added file destination: S3 Parquet")
    
    # Step 5: Execute pipeline
    print("\n[5/5] Executing pipeline...")
    print("-" * 60)
    
    result = pipeline.execute(batch_size=1000)
    
    # Print results
    print("\n" + "=" * 60)
    print("Pipeline Execution Summary")
    print("=" * 60)
    print(f"Pipeline ID:       {result['pipeline_id']}")
    print(f"Status:            {result['status'].upper()}")
    print(f"Records Processed: {result['metrics']['records_processed']}")
    print(f"Records Failed:    {result['metrics']['records_failed']}")
    print(f"Duration:          {result['metrics']['duration_seconds']:.2f} seconds")
    
    if result.get('errors'):
        print(f"\nErrors: {len(result['errors'])}")
        for error in result['errors'][:3]:  # Show first 3 errors
            print(f"  - {error}")
    
    print("\n" + "=" * 60)
    print("Pipeline completed successfully!" if result['status'] == 'success' else "Pipeline failed!")
    print("=" * 60)


if __name__ == "__main__":
    main()
