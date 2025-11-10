#!/usr/bin/env python3
"""
Setup script to create sample data in PostgreSQL
"""

import os
import sys
import pandas as pd
from sqlalchemy import create_engine

def setup_sample_data():
    """Create sample tables and data"""
    
    # Database connection
    db_config = {
        'host': os.getenv('SOURCE_DB_HOST', 'localhost'),
        'port': int(os.getenv('SOURCE_DB_PORT', 5432)),
        'database': os.getenv('SOURCE_DB_NAME', 'source_db'),
        'username': os.getenv('SOURCE_DB_USER', 'postgres'),
        'password': os.getenv('SOURCE_DB_PASSWORD', 'postgres')
    }
    
    connection_string = (
        f"postgresql://{db_config['username']}:{db_config['password']}"
        f"@{db_config['host']}:{db_config['port']}/{db_config['database']}"
    )
    
    engine = create_engine(connection_string)
    
    # Read sample data
    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(script_dir)
    data_dir = os.path.join(project_root, 'data')
    
    # Load customers
    customers_path = os.path.join(data_dir, 'sample_customers.csv')
    if os.path.exists(customers_path):
        customers_df = pd.read_csv(customers_path)
        customers_df.to_sql('customers', engine, if_exists='replace', index=False)
        print(f"✅ Loaded {len(customers_df)} customers")
    
    # Load orders
    orders_path = os.path.join(data_dir, 'sample_orders.csv')
    if os.path.exists(orders_path):
        orders_df = pd.read_csv(orders_path)
        orders_df.to_sql('orders', engine, if_exists='replace', index=False)
        print(f"✅ Loaded {len(orders_df)} orders")
    
    print("✅ Sample data setup complete!")

if __name__ == '__main__':
    setup_sample_data()

