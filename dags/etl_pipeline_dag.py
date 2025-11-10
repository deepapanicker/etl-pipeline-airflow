"""
ETL Pipeline DAG
Main ETL pipeline for extracting, transforming, and loading data
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

# Import custom modules
import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'src'))

from extractors.postgres_extractor import PostgresExtractor
from transformers.data_transformer import DataTransformer
from loaders.postgres_loader import PostgresLoader
from validators.data_validator import DataValidator

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

dag = DAG(
    'etl_pipeline',
    default_args=default_args,
    description='ETL Pipeline for Data Processing',
    schedule_interval='@daily',
    tags=['etl', 'data-pipeline'],
)


def extract_data(**context):
    """Extract data from source database"""
    extractor = PostgresExtractor()
    data = extractor.extract(
        table_name='source_table',
        query='SELECT * FROM source_table WHERE updated_at >= %s',
        params=[context['execution_date']]
    )
    context['ti'].xcom_push(key='extracted_data', value=data)
    return f"Extracted {len(data)} records"


def transform_data(**context):
    """Transform extracted data"""
    ti = context['ti']
    data = ti.xcom_pull(key='extracted_data', task_ids='extract')
    
    transformer = DataTransformer()
    transformed_data = transformer.transform(
        data=data,
        transformations=[
            'deduplicate',
            'clean_columns',
            'calculate_metrics',
            'validate_schema'
        ]
    )
    ti.xcom_push(key='transformed_data', value=transformed_data)
    return f"Transformed {len(transformed_data)} records"


def validate_data(**context):
    """Validate transformed data"""
    ti = context['ti']
    data = ti.xcom_pull(key='transformed_data', task_ids='transform')
    
    validator = DataValidator()
    validation_results = validator.validate(
        data=data,
        rules=[
            'not_null_check',
            'data_type_check',
            'range_check',
            'uniqueness_check'
        ]
    )
    
    if not validation_results['is_valid']:
        raise ValueError(f"Data validation failed: {validation_results['errors']}")
    
    ti.xcom_push(key='validation_results', value=validation_results)
    return "Data validation passed"


def load_data(**context):
    """Load validated data to target database"""
    ti = context['ti']
    data = ti.xcom_pull(key='transformed_data', task_ids='transform')
    
    loader = PostgresLoader()
    result = loader.load(
        data=data,
        target_table='target_table',
        load_mode='upsert',
        unique_key='id'
    )
    return f"Loaded {result['records_loaded']} records"


# Define tasks
extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform_data,
    dag=dag,
)

validate_task = PythonOperator(
    task_id='validate',
    python_callable=validate_data,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load',
    python_callable=load_data,
    dag=dag,
)

# Define task dependencies
extract_task >> transform_task >> validate_task >> load_task



