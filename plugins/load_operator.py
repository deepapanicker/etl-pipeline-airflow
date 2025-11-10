"""
Custom Airflow Operator for Data Loading
"""

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
import sys
import os
import pandas as pd

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))
from src.loaders.postgres_loader import PostgresLoader


class LoadOperator(BaseOperator):
    """Custom operator for loading data to target"""
    
    @apply_defaults
    def __init__(
        self,
        target_config,
        table_name,
        load_mode='append',
        unique_key=None,
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.target_config = target_config
        self.table_name = table_name
        self.load_mode = load_mode
        self.unique_key = unique_key
    
    def execute(self, context):
        """Execute loading"""
        self.log.info(f"Loading data to {self.table_name}")
        
        # Get transformed data
        data_dict = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')
        data = pd.DataFrame(data_dict)
        
        loader = PostgresLoader(self.target_config)
        
        result = loader.load(
            data,
            self.table_name,
            mode=self.load_mode,
            unique_key=self.unique_key
        )
        
        if result['status'] == 'success':
            self.log.info(f"Loaded {result['records_loaded']} records")
            return result['records_loaded']
        else:
            raise Exception(f"Load failed: {result.get('error', 'Unknown error')}")

