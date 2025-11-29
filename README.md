# Real-Time Anti-Money Laundering (AML) Transaction Monitoring Platform

## Overview
A comprehensive real-time AML transaction monitoring platform designed to process 20M+ daily transactions across 50+ countries, replacing overnight batch systems with sub-1-hour detection capabilities.

## Key Features
- **Real-time Processing**: Sub-1-hour transaction analysis vs. current 11-hour batch processing
- **Graph Analytics**: Shell company network detection using Spark GraphX
- **ML-based Detection**: Anomaly detection with reduced false positive rate (target: <20%)
- **90-day Lookback**: Smurfing pattern detection with extended windowing
- **Full Explainability**: Complete audit trail and model explainability for compliance
- **Data Lineage**: End-to-end tracking for regulatory compliance

## System Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Data Sources  │    │   Real-time      │    │   Analytics &   │
│                 │    │   Ingestion      │    │   Detection     │
│ • Core Banking  │────│ • Kafka Streams  │────│ • Spark Engine  │
│ • Card Systems  │    │ • Event Hubs     │    │ • Graph Analytics│
│ • Forex         │    │ • Message Queues │    │ • ML Models     │
│ • SWIFT         │    │                  │    │ • Rule Engine   │
└─────────────────┘    └──────────────────┘    └─────────────────┘
                                │                       │
                                ▼                       ▼
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Case Mgmt &   │    │   Compliance &   │    │   Monitoring &  │
│   Alerting      │    │   Reporting      │    │   Observability │
│                 │    │                  │    │                 │
│ • Real-time     │────│ • Audit Logging  │────│ • Model Perf    │
│   Alerts        │    │ • Data Lineage   │    │ • System Health │
│ • Investigation │    │ • Regulatory     │    │ • SLA Monitoring│
│   Workflow      │    │   Reporting      │    │ • Cost Tracking │
└─────────────────┘    └──────────────────┘    └─────────────────┘
```

## Technology Stack

### Core Processing
- **Apache Spark 3.4+**: Distributed processing engine
- **Scala 2.12/2.13**: High-performance Spark applications
- **Apache Kafka**: Real-time data streaming
- **Apache Airflow**: Workflow orchestration

### Machine Learning & Analytics
- **Python 3.9+**: ML models and APIs
- **PySpark**: Python Spark integration
- **MLflow**: Model versioning and deployment
- **GraphX**: Graph analytics for network detection

### Infrastructure & Storage
- **Apache Cassandra**: High-volume transaction storage
- **Apache HBase**: Real-time key-value access
- **Elasticsearch**: Search and analytics
- **Redis**: Caching and session management

### APIs & Interface
- **FastAPI**: High-performance Python APIs
- **React/TypeScript**: Analyst dashboard
- **Apache Superset**: Business intelligence dashboards

## Getting Started

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- Scala 2.12+
- Java 11+
- Apache Spark 3.4+

### Quick Start
```bash
# Clone and setup
git clone <repository>
cd aml_platform

# Start infrastructure
docker-compose up -d kafka cassandra elasticsearch redis

# Start Spark cluster
./scripts/start-spark.sh

# Install Python dependencies
pip install -r requirements.txt

# Start ML model training
python scripts/train_models.py

# Start the platform
./scripts/start-platform.sh
```

### Configuration
All configuration is managed through environment variables and YAML files in `config/`. See `config/config.yaml` for detailed settings.

## Documentation
- [Architecture Guide](./docs/architecture.md)
- [API Documentation](./docs/api.md)
- [Model Documentation](./docs/models.md)
- [Deployment Guide](./docs/deployment.md)
- [Compliance Guide](./docs/compliance.md)

## License
Proprietary - Digital Banking AML Platform