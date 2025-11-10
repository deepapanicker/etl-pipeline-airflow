"""
Custom Airflow Operator for Data Transformation
"""

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
import sys
import os
import pandas as pd

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))
from src.transformers.data_transformer import DataTransformer


class TransformOperator(BaseOperator):
    """Custom operator for transforming data"""
    
    @apply_defaults
    def __init__(
        self,
        transformations=None,
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.transformations = transformations or []
    
    def execute(self, context):
        """Execute transformation"""
        self.log.info("Transforming data")
        
        # Get data from previous task
        data_dict = context['ti'].xcom_pull(key='extracted_data', task_ids='extract')
        data = pd.DataFrame(data_dict)
        
        transformer = DataTransformer()
        
        # Apply transformations
        for transform in self.transformations:
            transform_type = transform.get('type')
            
            if transform_type == 'clean_strings':
                columns = transform.get('columns', [])
                data = transformer.clean_strings(data, columns)
            
            elif transform_type == 'normalize_emails':
                column = transform.get('column', 'email')
                data = transformer.normalize_emails(data, column)
            
            elif transform_type == 'deduplicate':
                key_columns = transform.get('key_columns', [])
                data = transformer.deduplicate(data, key_columns)
            
            else:
                self.log.warning(f"Unknown transformation type: {transform_type}")
        
        # Store transformed data
        context['ti'].xcom_push(key='transformed_data', value=data.to_dict())
        
        self.log.info(f"Transformed {len(data)} records")
        return len(data)

