#!/bin/bash

# ==============================================
# AML Platform Deployment Script
# Comprehensive deployment script for the AML Transaction Monitoring Platform
# ==============================================

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
PROJECT_NAME="aml-platform"
COMPOSE_FILE="docker-compose.yml"
ENV_FILE=".env"

# Functions for logging
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to check prerequisites
check_prerequisites() {
    log_info "Checking prerequisites..."
    
    # Check Docker
    if ! command -v docker &> /dev/null; then
        log_error "Docker is not installed. Please install Docker first."
        exit 1
    fi
    
    # Check Docker Compose
    if ! command -v docker-compose &> /dev/null && ! docker compose version &> /dev/null; then
        log_error "Docker Compose is not installed. Please install Docker Compose first."
        exit 1
    fi
    
    # Check available memory
    TOTAL_MEM=$(free -g | awk '/^Mem:/{print $2}')
    if [ $TOTAL_MEM -lt 16 ]; then
        log_warning "Less than 16GB of memory detected. This may cause performance issues."
        log_warning "Recommended: 32GB+ for production deployment."
    fi
    
    log_success "Prerequisites check completed"
}

# Function to create environment file
create_env_file() {
    if [ ! -f "$ENV_FILE" ]; then
        log_info "Creating environment file..."
        cat > "$ENV_FILE" << EOF
# ==============================================
# AML Platform Environment Configuration
# ==============================================

# Docker configuration
COMPOSE_PROJECT_NAME=$PROJECT_NAME
COMPOSE_FILE=$COMPOSE_FILE

# Application settings
APP_ENV=production
APP_DEBUG=false
APP_LOG_LEVEL=INFO

# Database configuration
POSTGRES_USER=aml_user
POSTGRES_PASSWORD=aml_secure_password_2023
POSTGRES_DB=aml_platform

# Kafka configuration
KAFKA_BROKERS=kafka:9092
KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181

# Cassandra configuration
CASSANDRA_CLUSTER_NAME=AML Cluster
CASSANDRA_USER=cassandra
CASSANDRA_PASSWORD=cassandra

# Elasticsearch configuration
ELASTICSEARCH_CLUSTER_NAME=aml-search
ELASTICSEARCH_DATA_PATH=/usr/share/elasticsearch/data

# Redis configuration
REDIS_PASSWORD=redis_secure_password_2023

# MLflow configuration
MLFLOW_BACKEND_STORE_URI=postgresql://mlflow:mlflow@postgres:5432/mlflow
MLFLOW_ARTIFACT_ROOT=/mlflow/artifacts

# Application secrets (change these in production)
SECRET_KEY=aml_super_secret_key_2023_change_in_production
JWT_SECRET_KEY=aml_jwt_secret_key_2023_change_in_production

# Email configuration (optional)
SMTP_SERVER=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your_email@bank.com
SMTP_PASSWORD=your_email_password
ALERT_RECIPIENTS=aml-team@bank.com

# Monitoring configuration
PROMETHEUS_RETENTION=30d
GRAFANA_ADMIN_PASSWORD=admin123_change_me

# Performance settings
SPARK_EXECUTOR_INSTANCES=4
SPARK_EXECUTOR_MEMORY=8g
SPARK_DRIVER_MEMORY=4g
SPARK_CORES=4

# Compliance settings
COMPLIANCE_RETENTION_DAYS=2555
AUDIT_LOG_RETENTION_DAYS=2555
EOF
        log_success "Environment file created: $ENV_FILE"
    else
        log_info "Environment file already exists: $ENV_FILE"
    fi
}

# Function to setup SSL certificates (optional)
setup_ssl_certificates() {
    if [ "$1" = "--ssl" ]; then
        log_info "Setting up SSL certificates..."
        
        # Create SSL directory
        mkdir -p ssl
        
        # Generate self-signed certificate (for development)
        openssl req -x509 -newkey rsa:4096 -keyout ssl/key.pem -out ssl/cert.pem -days 365 -nodes \
            -subj "/C=US/ST=State/L=City/O=Bank/OU=AML/CN=localhost" 2>/dev/null || true
        
        log_success "SSL certificates generated in ssl/ directory"
    fi
}

# Function to start the platform
start_platform() {
    log_info "Starting AML Platform..."
    
    # Pull latest images
    log_info "Pulling latest Docker images..."
    docker-compose pull || true
    
    # Build services
    log_info "Building services..."
    docker-compose build --parallel
    
    # Start services
    log_info "Starting services..."
    docker-compose up -d
    
    # Wait for services to be healthy
    log_info "Waiting for services to start..."
    sleep 30
    
    # Check service health
    check_health
    
    log_success "AML Platform started successfully!"
}

# Function to check service health
check_health() {
    log_info "Checking service health..."
    
    # Check essential services
    services=("cassandra1" "cassandra2" "cassandra3" "kafka" "elasticsearch" "redis")
    
    for service in "${services[@]}"; do
        if docker-compose ps "$service" | grep -q "Up"; then
            log_success "$service is running"
        else
            log_error "$service is not running properly"
        fi
    done
    
    # Check API health
    if curl -f http://localhost:8000/health > /dev/null 2>&1; then
        log_success "AML API is healthy"
    else
        log_warning "AML API health check failed (may still be starting)"
    fi
}

# Function to stop the platform
stop_platform() {
    log_info "Stopping AML Platform..."
    docker-compose down
    log_success "AML Platform stopped"
}

# Function to restart the platform
restart_platform() {
    log_info "Restarting AML Platform..."
    stop_platform
    sleep 5
    start_platform
}

# Function to show logs
show_logs() {
    log_info "Showing logs for all services..."
    docker-compose logs -f --tail=100
}

# Function to show status
show_status() {
    log_info "AML Platform Status:"
    docker-compose ps
    
    echo ""
    log_info "Service URLs:"
    echo "- AML API: http://localhost:8000"
    echo "- API Documentation: http://localhost:8000/api/docs"
    echo "- Spark Master: http://localhost:8080"
    echo "- Airflow: http://localhost:8080"
    echo "- Grafana: http://localhost:3000 (admin/admin123)"
    echo "- Prometheus: http://localhost:9090"
    echo "- MLflow: http://localhost:5000"
    echo "- Elasticsearch: http://localhost:9200"
    echo "- Jupyter Lab: http://localhost:8888"
}

# Function to initialize database schema
init_database() {
    log_info "Initializing database schema..."
    
    # Wait for Cassandra to be ready
    log_info "Waiting for Cassandra cluster to be ready..."
    timeout=120
    counter=0
    until docker-compose exec -T cassandra1 cqlsh -e "SELECT * FROM system.local;" > /dev/null 2>&1; do
        counter=$((counter + 1))
        if [ $counter -gt $timeout ]; then
            log_error "Cassandra did not become ready in time"
            exit 1
        fi
        echo "Waiting for Cassandra... ($counter/$timeout)"
        sleep 2
    done
    
    log_success "Cassandra cluster is ready"
    
    # Initialize schema (would run actual CQL scripts in production)
    log_info "Creating database tables..."
    
    # Create keyspace
    docker-compose exec -T cassandra1 cqlsh -e "
        CREATE KEYSPACE IF NOT EXISTS aml_platform 
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};
        
        USE aml_platform;
        
        CREATE TABLE IF NOT EXISTS transactions (
            transaction_id text PRIMARY KEY,
            transaction_type text,
            amount double,
            currency text,
            timestamp timestamp,
            source_account text,
            destination_account text,
            source_party text,
            destination_party text,
            cross_border boolean,
            ml_anomaly_score double,
            risk_level text,
            created_at timestamp
        );
        
        CREATE TABLE IF NOT EXISTS alerts (
            alert_id text PRIMARY KEY,
            transaction_id text,
            alert_type text,
            risk_level text,
            confidence_score double,
            triggered_rules list<text>,
            status text,
            created_at timestamp,
            assigned_to text
        );
        
        CREATE TABLE IF NOT EXISTS cases (
            case_id text PRIMARY KEY,
            title text,
            description text,
            priority text,
            status text,
            primary_alert_id text,
            assigned_to text,
            created_at timestamp,
            updated_at timestamp
        );
    " || log_warning "Some Cassandra initialization may have failed (this is normal for first run)"
    
    log_success "Database schema initialized"
}

# Function to load sample data
load_sample_data() {
    log_info "Loading sample data..."
    
    # Start data simulator
    docker-compose up -d data-simulator
    
    log_success "Sample data loading started"
    log_info "Check logs: docker-compose logs -f data-simulator"
}

# Function to backup data
backup_data() {
    log_info "Creating data backup..."
    
    BACKUP_DIR="backup_$(date +%Y%m%d_%H%M%S)"
    mkdir -p "$BACKUP_DIR"
    
    # Backup volumes
    docker run --rm -v aml-platform_cassandra1-data:/data -v $(pwd)/$BACKUP_DIR:/backup alpine tar czf /backup/cassandra1_data.tar.gz /data
    docker run --rm -v aml-platform_postgres-db-volume:/data -v $(pwd)/$BACKUP_DIR:/backup alpine tar czf /backup/postgres_data.tar.gz /data
    docker run --rm -v aml-platform_elasticsearch-data:/data -v $(pwd)/$BACKUP_DIR:/backup alpine tar czf /backup/elasticsearch_data.tar.gz /data
    
    log_success "Backup created in $BACKUP_DIR"
}

# Function to clean up
cleanup() {
    log_info "Cleaning up AML Platform..."
    
    # Stop services
    docker-compose down -v --remove-orphans
    
    # Remove unused images and volumes
    docker system prune -f
    docker volume prune -f
    
    log_success "Cleanup completed"
}

# Function to show help
show_help() {
    echo "AML Platform Deployment Script"
    echo ""
    echo "Usage: $0 [COMMAND] [OPTIONS]"
    echo ""
    echo "Commands:"
    echo "  start           Start the AML platform"
    echo "  stop            Stop the AML platform"
    echo "  restart         Restart the AML platform"
    echo "  status          Show platform status and URLs"
    echo "  logs            Show service logs"
    echo "  health          Check service health"
    echo "  init-db         Initialize database schema"
    echo "  load-data       Load sample data"
    echo "  backup          Create data backup"
    echo "  cleanup         Clean up platform and resources"
    echo "  help            Show this help message"
    echo ""
    echo "Options:"
    echo "  --ssl           Enable SSL certificates"
    echo "  --dev           Development mode with debug settings"
    echo ""
    echo "Examples:"
    echo "  $0 start                    # Start the platform"
    echo "  $0 start --ssl              # Start with SSL"
    echo "  $0 init-db                  # Initialize database"
    echo "  $0 load-data                # Load sample data"
}

# Main script logic
main() {
    case "${1:-help}" in
        "start")
            check_prerequisites
            create_env_file
            setup_ssl_certificates "$2"
            start_platform
            ;;
        "stop")
            stop_platform
            ;;
        "restart")
            restart_platform
            ;;
        "status")
            show_status
            ;;
        "logs")
            show_logs
            ;;
        "health")
            check_health
            ;;
        "init-db")
            init_database
            ;;
        "load-data")
            load_sample_data
            ;;
        "backup")
            backup_data
            ;;
        "cleanup")
            cleanup
            ;;
        "help"|"-h"|"--help")
            show_help
            ;;
        *)
            log_error "Unknown command: $1"
            show_help
            exit 1
            ;;
    esac
}

# Run main function with all arguments
main "$@"