# ETL Pipeline Examples

This directory contains example scripts demonstrating how to use the ETL pipeline components.

## Files

### `basic_etl_example.py`

A simple ETL pipeline example that runs without Airflow. Demonstrates:
- Data extraction from PostgreSQL
- Data transformation (cleaning, normalization, deduplication)
- Data validation
- Data loading to target database

**Usage:**
```bash
# Set environment variables
export SOURCE_DB_HOST=localhost
export SOURCE_DB_NAME=source_db
export TARGET_DB_NAME=target_db

# Run example
python examples/basic_etl_example.py
```

### `airflow_dag_example.py`

An example Airflow DAG that orchestrates the ETL pipeline. Shows:
- Creating a DAG with tasks
- Using PythonOperator for ETL tasks
- Passing data between tasks using XCom
- Error handling and retries

**Usage:**
1. Copy to `dags/` directory
2. Ensure Airflow is running
3. Enable the DAG in Airflow UI
4. Trigger manually or wait for schedule

## Running Examples

### Prerequisites

1. **Database Setup**: Ensure PostgreSQL is running with source and target databases
2. **Environment Variables**: Set database connection details
3. **Dependencies**: Install requirements.txt

### Basic ETL Example

```bash
# Set environment variables
export SOURCE_DB_HOST=localhost
export SOURCE_DB_PORT=5432
export SOURCE_DB_NAME=source_db
export SOURCE_DB_USER=postgres
export SOURCE_DB_PASSWORD=your_password

export TARGET_DB_HOST=localhost
export TARGET_DB_PORT=5432
export TARGET_DB_NAME=target_db
export TARGET_DB_USER=postgres
export TARGET_DB_PASSWORD=your_password

# Run
python examples/basic_etl_example.py
```

### Airflow DAG Example

1. **Copy DAG to Airflow:**
   ```bash
   cp examples/airflow_dag_example.py dags/
   ```

2. **Start Airflow:**
   ```bash
   airflow scheduler
   airflow webserver
   ```

3. **Access UI:** http://localhost:8080

4. **Enable and trigger DAG**

## Customization

### Modify Extraction

Edit the extract step to change source table or add filters:
```python
raw_data = extractor.extract_query(
    "SELECT * FROM customers WHERE created_at > '2024-01-01'"
)
```

### Add Transformations

Add custom transformations:
```python
# Add new column
transformed_data['full_name'] = (
    transformed_data['first_name'] + ' ' + transformed_data['last_name']
)

# Calculate metrics
transformed_data['order_count'] = transformed_data.groupby('customer_id')['order_id'].transform('count')
```

### Custom Validation

Add custom validation rules:
```python
# Custom validation
def validate_customer_age(data):
    if 'age' in data.columns:
        invalid = data[(data['age'] < 0) | (data['age'] > 150)]
        if len(invalid) > 0:
            return {'passed': False, 'errors': ['Invalid age values found']}
    return {'passed': True}
```

## Best Practices

1. **Error Handling**: Always wrap ETL operations in try-except blocks
2. **Logging**: Use logging for debugging and monitoring
3. **Validation**: Validate data at each stage
4. **Idempotency**: Design pipelines to be rerunnable safely
5. **Configuration**: Use config files or environment variables for settings

