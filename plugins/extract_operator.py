"""
Custom Airflow Operator for Data Extraction
"""

from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
import sys
import os

# Add src to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))
from src.extractors.postgres_extractor import PostgresExtractor


class ExtractOperator(BaseOperator):
    """Custom operator for extracting data from source"""
    
    @apply_defaults
    def __init__(
        self,
        source_config,
        table_name=None,
        query=None,
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.source_config = source_config
        self.table_name = table_name
        self.query = query
    
    def execute(self, context):
        """Execute extraction"""
        self.log.info(f"Extracting data from {self.table_name or 'query'}")
        
        extractor = PostgresExtractor(self.source_config)
        
        if self.query:
            data = extractor.extract_query(self.query)
        elif self.table_name:
            data = extractor.extract_table(self.table_name)
        else:
            raise ValueError("Either table_name or query must be provided")
        
        # Store in XCom
        context['ti'].xcom_push(key='extracted_data', value=data.to_dict())
        
        self.log.info(f"Extracted {len(data)} records")
        return len(data)

