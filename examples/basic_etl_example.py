"""
Basic ETL Pipeline Example

This example demonstrates a simple ETL pipeline without Airflow.
"""

import sys
import os
import logging

# Add parent directory to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.extractors.postgres_extractor import PostgresExtractor
from src.transformers.data_transformer import DataTransformer
from src.loaders.postgres_loader import PostgresLoader
from src.validators.data_validator import DataValidator

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)


def main():
    """Main ETL pipeline example"""
    print("=" * 60)
    print("ETL Pipeline - Basic Example")
    print("=" * 60)
    print()
    
    # Database configuration
    source_config = {
        'host': os.getenv('SOURCE_DB_HOST', 'localhost'),
        'port': int(os.getenv('SOURCE_DB_PORT', 5432)),
        'database': os.getenv('SOURCE_DB_NAME', 'source_db'),
        'username': os.getenv('SOURCE_DB_USER', 'postgres'),
        'password': os.getenv('SOURCE_DB_PASSWORD', 'postgres')
    }
    
    target_config = {
        'host': os.getenv('TARGET_DB_HOST', 'localhost'),
        'port': int(os.getenv('TARGET_DB_PORT', 5432)),
        'database': os.getenv('TARGET_DB_NAME', 'target_db'),
        'username': os.getenv('TARGET_DB_USER', 'postgres'),
        'password': os.getenv('TARGET_DB_PASSWORD', 'postgres')
    }
    
    try:
        # 1. Extract
        print("1. Extracting data from source...")
        extractor = PostgresExtractor(source_config)
        raw_data = extractor.extract_table('customers')
        print(f"   ✅ Extracted {len(raw_data)} records")
        print()
        
        # 2. Transform
        print("2. Transforming data...")
        transformer = DataTransformer()
        
        # Clean strings
        transformed_data = transformer.clean_strings(raw_data, ['first_name', 'last_name', 'email'])
        
        # Normalize emails
        transformed_data = transformer.normalize_emails(transformed_data, 'email')
        
        # Deduplicate
        transformed_data = transformer.deduplicate(transformed_data, ['customer_id'])
        
        print(f"   ✅ Transformed {len(transformed_data)} records")
        print()
        
        # 3. Validate
        print("3. Validating data...")
        validator = DataValidator()
        
        # Validate not null
        null_check = validator.validate_not_null(transformed_data, ['customer_id', 'email'])
        if not null_check['passed']:
            print(f"   ⚠️  Null validation failed: {null_check['errors']}")
        else:
            print("   ✅ Null validation passed")
        
        # Validate email format
        email_check = validator.validate_email_format(transformed_data, 'email')
        if not email_check['passed']:
            print(f"   ⚠️  Email validation failed: {email_check['errors']}")
        else:
            print("   ✅ Email validation passed")
        print()
        
        # 4. Load
        print("4. Loading data to target...")
        loader = PostgresLoader(target_config)
        load_result = loader.load(
            transformed_data,
            'customers_clean',
            mode='upsert',
            unique_key='customer_id'
        )
        
        if load_result['status'] == 'success':
            print(f"   ✅ Loaded {load_result['records_loaded']} records")
        else:
            print(f"   ❌ Load failed: {load_result.get('error', 'Unknown error')}")
        print()
        
        print("=" * 60)
        print("✅ ETL Pipeline completed successfully!")
        print("=" * 60)
        
    except Exception as e:
        logger.error(f"ETL Pipeline failed: {str(e)}", exc_info=True)
        print(f"❌ Error: {str(e)}")
        raise


if __name__ == '__main__':
    main()

