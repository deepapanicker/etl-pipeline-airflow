# ETL Pipeline with Apache Airflow

A production-ready ETL pipeline framework built with Apache Airflow, Python, and PostgreSQL. This project demonstrates best practices for building scalable, maintainable data pipelines with proper error handling, logging, and monitoring.

## 🚀 Features

- **Modular Pipeline Design**: Reusable components for extraction, transformation, and loading
- **Airflow DAGs**: Orchestrated workflows with dependencies and scheduling
- **Data Validation**: Built-in data quality checks and validation rules
- **Error Handling**: Comprehensive error handling and retry mechanisms
- **Logging & Monitoring**: Detailed logging and monitoring capabilities
- **Database Support**: PostgreSQL, MySQL, and SQL Server connectors
- **Cloud Ready**: Designed for AWS, GCP, and Azure deployment

## 📋 Prerequisites

- Python 3.8+
- PostgreSQL 12+ (or Docker)
- Apache Airflow 2.5+
- Docker & Docker Compose (optional, for local development)

## 🛠️ Installation

### 1. Clone the repository

```bash
git clone https://github.com/deepapanicker/etl-pipeline-airflow.git
cd etl-pipeline-airflow
```

### 2. Create virtual environment

```bash
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Set up environment variables

```bash
cp .env.example .env
# Edit .env with your database credentials
```

### 5. Initialize Airflow

```bash
# Set Airflow home
export AIRFLOW_HOME=$(pwd)/airflow_home

# Initialize Airflow database
airflow db init

# Create admin user
airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin
```

### 6. Start Airflow

```bash
# Start scheduler
airflow scheduler

# In another terminal, start webserver
airflow webserver --port 8080
```

Access Airflow UI at: http://localhost:8080

## 📁 Project Structure

```
etl-pipeline-airflow/
├── dags/                      # Airflow DAG definitions
│   ├── etl_pipeline_dag.py    # Main ETL pipeline DAG
│   └── data_quality_dag.py   # Data quality validation DAG
├── plugins/                   # Custom Airflow operators
│   ├── extract_operator.py
│   ├── transform_operator.py
│   └── load_operator.py
├── src/                       # Source code
│   ├── extractors/           # Data extraction modules
│   ├── transformers/         # Data transformation modules
│   ├── loaders/              # Data loading modules
│   └── validators/           # Data validation modules
├── config/                    # Configuration files
│   ├── database_config.yaml
│   └── pipeline_config.yaml
├── tests/                     # Unit and integration tests
├── scripts/                   # Utility scripts
├── data/                      # Sample data files
├── logs/                      # Log files
├── requirements.txt           # Python dependencies
├── docker-compose.yml         # Docker setup for local development
└── README.md
```

## 🔧 Configuration

### Database Configuration

Edit `config/database_config.yaml`:

```yaml
source_db:
  type: postgresql
  host: localhost
  port: 5432
  database: source_db
  username: user
  password: password

target_db:
  type: postgresql
  host: localhost
  port: 5432
  database: target_db
  username: user
  password: password
```

### Pipeline Configuration

Edit `config/pipeline_config.yaml`:

```yaml
pipelines:
  - name: customer_data_pipeline
    schedule: "0 2 * * *"  # Daily at 2 AM
    source_tables:
      - customers
      - orders
    transformations:
      - deduplicate
      - validate_email
      - calculate_metrics
    target_table: customer_analytics
```

## 📊 Usage

### Running a Pipeline

1. **Via Airflow UI**: Navigate to Airflow UI and trigger the DAG manually
2. **Via CLI**:
   ```bash
   airflow dags trigger etl_pipeline_dag
   ```

### Creating Custom Pipelines

1. Create a new DAG file in `dags/`
2. Define your pipeline using the custom operators
3. Add configuration to `config/pipeline_config.yaml`

Example:

```python
from datetime import datetime, timedelta
from airflow import DAG
from plugins.extract_operator import ExtractOperator
from plugins.transform_operator import TransformOperator
from plugins.load_operator import LoadOperator

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'custom_etl_pipeline',
    default_args=default_args,
    description='Custom ETL Pipeline',
    schedule_interval='@daily',
    catchup=False,
)

extract = ExtractOperator(
    task_id='extract_data',
    source_config='config/database_config.yaml',
    dag=dag,
)

transform = TransformOperator(
    task_id='transform_data',
    transformation_rules='config/transformations.yaml',
    dag=dag,
)

load = LoadOperator(
    task_id='load_data',
    target_config='config/database_config.yaml',
    dag=dag,
)

extract >> transform >> load
```

## 🧪 Testing

```bash
# Run unit tests
pytest tests/unit/

# Run integration tests
pytest tests/integration/

# Run all tests with coverage
pytest --cov=src tests/
```

## 🐳 Docker Deployment

```bash
# Build and start services
docker-compose up -d

# View logs
docker-compose logs -f

# Stop services
docker-compose down
```

## 📈 Monitoring

- **Airflow UI**: Monitor DAG runs, task status, and logs
- **Logs**: Check `logs/` directory for detailed execution logs
- **Metrics**: Integration with Prometheus/Grafana (optional)

## 🔒 Security Best Practices

- Store credentials in environment variables or secrets manager
- Use SSL/TLS for database connections
- Implement proper access controls
- Regular security audits

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 👤 Author

**Deepa Govinda Panicker**

- GitHub: [@deepapanicker](https://github.com/deepapanicker)
- Portfolio: [deepapanicker.com](https://deepapanicker.com)

## 🙏 Acknowledgments

- Apache Airflow community
- Python data engineering community

