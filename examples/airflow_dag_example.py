"""
Airflow DAG Example

This example shows how to create a custom Airflow DAG using the ETL components.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# Import ETL components
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

from src.extractors.postgres_extractor import PostgresExtractor
from src.transformers.data_transformer import DataTransformer
from src.loaders.postgres_loader import PostgresLoader
from src.validators.data_validator import DataValidator


# Default arguments
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}


def extract_task(**context):
    """Extract data from source"""
    source_config = {
        'host': os.getenv('SOURCE_DB_HOST', 'localhost'),
        'port': int(os.getenv('SOURCE_DB_PORT', 5432)),
        'database': os.getenv('SOURCE_DB_NAME', 'source_db'),
        'username': os.getenv('SOURCE_DB_USER', 'postgres'),
        'password': os.getenv('SOURCE_DB_PASSWORD', 'postgres')
    }
    
    extractor = PostgresExtractor(source_config)
    data = extractor.extract_table('customers')
    
    # Store in XCom for next task
    context['ti'].xcom_push(key='extracted_data', value=data.to_dict())
    return len(data)


def transform_task(**context):
    """Transform data"""
    # Get data from previous task
    data_dict = context['ti'].xcom_pull(key='extracted_data', task_ids='extract')
    
    import pandas as pd
    data = pd.DataFrame(data_dict)
    
    transformer = DataTransformer()
    data = transformer.clean_strings(data, ['first_name', 'last_name', 'email'])
    data = transformer.normalize_emails(data, 'email')
    data = transformer.deduplicate(data, ['customer_id'])
    
    # Store transformed data
    context['ti'].xcom_push(key='transformed_data', value=data.to_dict())
    return len(data)


def validate_task(**context):
    """Validate data"""
    data_dict = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')
    
    import pandas as pd
    data = pd.DataFrame(data_dict)
    
    validator = DataValidator()
    null_check = validator.validate_not_null(data, ['customer_id', 'email'])
    email_check = validator.validate_email_format(data, 'email')
    
    if not null_check['passed'] or not email_check['passed']:
        raise ValueError("Data validation failed")
    
    return "Validation passed"


def load_task(**context):
    """Load data to target"""
    data_dict = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')
    
    import pandas as pd
    data = pd.DataFrame(data_dict)
    
    target_config = {
        'host': os.getenv('TARGET_DB_HOST', 'localhost'),
        'port': int(os.getenv('TARGET_DB_PORT', 5432)),
        'database': os.getenv('TARGET_DB_NAME', 'target_db'),
        'username': os.getenv('TARGET_DB_USER', 'postgres'),
        'password': os.getenv('TARGET_DB_PASSWORD', 'postgres')
    }
    
    loader = PostgresLoader(target_config)
    result = loader.load(data, 'customers_clean', mode='upsert', unique_key='customer_id')
    
    return result['records_loaded']


# Define DAG
dag = DAG(
    'etl_pipeline_example',
    default_args=default_args,
    description='Example ETL Pipeline DAG',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'example'],
)

# Define tasks
extract = PythonOperator(
    task_id='extract',
    python_callable=extract_task,
    dag=dag,
)

transform = PythonOperator(
    task_id='transform',
    python_callable=transform_task,
    dag=dag,
)

validate = PythonOperator(
    task_id='validate',
    python_callable=validate_task,
    dag=dag,
)

load = PythonOperator(
    task_id='load',
    python_callable=load_task,
    dag=dag,
)

# Define task dependencies
extract >> transform >> validate >> load

