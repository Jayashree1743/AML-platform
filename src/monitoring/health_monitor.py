"""
AML Platform Monitoring and Alerting System
Comprehensive monitoring for system health, model performance, and compliance
"""

import time
import psutil
import requests
import json
from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
from dataclasses import dataclass, field
from enum import Enum
import smtplib
from email.mime.text import MimeText
from email.mime.multipart import MimeMultipart

from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider
from elasticsearch import Elasticsearch
import redis

@dataclass
class MetricThreshold:
    """Metric threshold definition"""
    metric_name: str
    warning_threshold: float
    critical_threshold: float
    comparison_operator: str = "gt"  # gt, lt, eq
    
    def evaluate(self, value: float) -> str:
        """Evaluate metric against thresholds"""
        if self.comparison_operator == "gt":
            if value >= self.critical_threshold:
                return "critical"
            elif value >= self.warning_threshold:
                return "warning"
        elif self.comparison_operator == "lt":
            if value <= self.critical_threshold:
                return "critical"
            elif value <= self.warning_threshold:
                return "warning"
        
        return "normal"

@dataclass
class HealthAlert:
    """Health alert definition"""
    alert_id: str
    service_name: str
    severity: str  # critical, warning, info
    message: str
    timestamp: datetime
    metric_value: Optional[float] = None
    threshold: Optional[MetricThreshold] = None

@dataclass
class SystemMetrics:
    """System metrics collection"""
    timestamp: datetime
    cpu_percent: float
    memory_percent: float
    disk_percent: float
    network_io: Dict[str, float]
    process_count: int
    load_average: List[float]

@dataclass
class ServiceHealth:
    """Individual service health status"""
    service_name: str
    status: str  # healthy, degraded, unhealthy
    response_time_ms: float
    error_rate: float
    last_check: datetime
    dependencies: List[str]
    metadata: Dict[str, Any] = field(default_factory=dict)

class HealthMonitor:
    """Main system health monitoring service"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        
        # Service configurations
        self.cassandra_config = config.get('cassandra', {})
        self.elasticsearch_config = config.get('elasticsearch', {})
        self.kafka_config = config.get('kafka', {})
        self.redis_config = config.get('redis', {})
        
        # Alert thresholds
        self.thresholds = {
            'cpu_usage': MetricThreshold('cpu_usage', 80.0, 95.0),
            'memory_usage': MetricThreshold('memory_usage', 85.0, 95.0),
            'disk_usage': MetricThreshold('disk_usage', 90.0, 98.0),
            'response_time': MetricThreshold('response_time', 500.0, 2000.0),
            'error_rate': MetricThreshold('error_rate', 5.0, 10.0),
            'model_accuracy': MetricThreshold('model_accuracy', 80.0, 70.0, "lt")
        }
        
        # Alert history
        self.alert_history: List[HealthAlert] = []
        
        # Email configuration
        self.email_config = config.get('email', {})
        
    def check_all_services(self) -> Dict[str, Any]:
        """Check health of all platform services"""
        
        health_status = {
            'overall_status': 'healthy',
            'timestamp': datetime.now().isoformat(),
            'services': {},
            'system_metrics': self.collect_system_metrics(),
            'alerts': []
        }
        
        # Check individual services
        services_to_check = [
            ('kafka', self.check_kafka_health),
            ('cassandra', self.check_cassandra_health),
            ('elasticsearch', self.check_elasticsearch_health),
            ('redis', self.check_redis_health),
            ('spark', self.check_spark_health),
            ('api', self.check_api_health)
        ]
        
        unhealthy_services = 0
        
        for service_name, check_function in services_to_check:
            try:
                service_health = check_function()
                health_status['services'][service_name] = service_health
                
                if service_health.status != 'healthy':
                    unhealthy_services += 1
                    self.create_health_alert(
                        service_name, 
                        'degraded' if service_health.status == 'degraded' else 'critical',
                        f"{service_name} service health check failed"
                    )
                    
            except Exception as e:
                health_status['services'][service_name] = ServiceHealth(
                    service_name=service_name,
                    status='unhealthy',
                    response_time_ms=0,
                    error_rate=100,
                    last_check=datetime.now(),
                    dependencies=[],
                    metadata={'error': str(e)}
                )
                unhealthy_services += 1
                
                self.create_health_alert(
                    service_name,
                    'critical',
                    f"{service_name} health check error: {str(e)}"
                )
        
        # Determine overall status
        if unhealthy_services == 0:
            health_status['overall_status'] = 'healthy'
        elif unhealthy_services <= len(services_to_check) * 0.2:
            health_status['overall_status'] = 'degraded'
        else:
            health_status['overall_status'] = 'unhealthy'
        
        # Add alerts to status
        recent_alerts = [alert for alert in self.alert_history 
                        if alert.timestamp > datetime.now() - timedelta(minutes=15)]
        health_status['alerts'] = [
            {
                'service_name': alert.service_name,
                'severity': alert.severity,
                'message': alert.message,
                'timestamp': alert.timestamp.isoformat()
            } for alert in recent_alerts
        ]
        
        return health_status
    
    def collect_system_metrics(self) -> SystemMetrics:
        """Collect system-level metrics"""
        
        # CPU and memory
        cpu_percent = psutil.cpu_percent(interval=1)
        memory = psutil.virtual_memory()
        disk = psutil.disk_usage('/')
        
        # Network I/O
        network_io = psutil.net_io_counters()
        network_stats = {
            'bytes_sent': network_io.bytes_sent,
            'bytes_recv': network_io.bytes_recv,
            'packets_sent': network_io.packets_sent,
            'packets_recv': network_io.packets_recv
        }
        
        # Load average (Unix systems)
        try:
            load_avg = list(os.getloadavg()) if hasattr(os, 'getloadavg') else [0, 0, 0]
        except:
            load_avg = [0, 0, 0]
        
        return SystemMetrics(
            timestamp=datetime.now(),
            cpu_percent=cpu_percent,
            memory_percent=memory.percent,
            disk_percent=(disk.used / disk.total) * 100,
            network_io=network_stats,
            process_count=len(psutil.pids()),
            load_average=load_avg
        )
    
    def check_kafka_health(self) -> ServiceHealth:
        """Check Kafka cluster health"""
        
        try:
            # Test connection to Kafka broker
            kafka_brokers = self.kafka_config.get('bootstrap_servers', 'localhost:9092')
            
            # Simple connection test (would use kafka-python in production)
            response_time = time.time()
            
            # Mock Kafka health check
            is_healthy = True  # Would check actual Kafka metrics
            response_time = (time.time() - response_time) * 1000
            
            return ServiceHealth(
                service_name='kafka',
                status='healthy' if is_healthy else 'unhealthy',
                response_time_ms=response_time,
                error_rate=0.0,
                last_check=datetime.now(),
                dependencies=['zookeeper']
            )
            
        except Exception as e:
            return ServiceHealth(
                service_name='kafka',
                status='unhealthy',
                response_time_ms=0,
                error_rate=100,
                last_check=datetime.now(),
                dependencies=['zookeeper'],
                metadata={'error': str(e)}
            )
    
    def check_cassandra_health(self) -> ServiceHealth:
        """Check Cassandra cluster health"""
        
        try:
            # Connect to Cassandra
            cluster_ips = self.cassandra_config.get('cluster_ips', ['localhost:9042'])
            
            auth_provider = PlainTextAuthProvider(
                username=self.cassandra_config.get('username', 'cassandra'),
                password=self.cassandra_config.get('password', 'cassandra')
            )
            
            cluster = Cluster(cluster_ips, auth_provider=auth_provider)
            start_time = time.time()
            session = cluster.connect()
            
            # Execute simple query to test connectivity
            result = session.execute("SELECT now() FROM system.local").one()
            response_time = (time.time() - start_time) * 1000
            
            session.shutdown()
            cluster.shutdown()
            
            is_healthy = result is not None
            
            return ServiceHealth(
                service_name='cassandra',
                status='healthy' if is_healthy else 'unhealthy',
                response_time_ms=response_time,
                error_rate=0.0 if is_healthy else 100.0,
                last_check=datetime.now(),
                dependencies=[]
            )
            
        except Exception as e:
            return ServiceHealth(
                service_name='cassandra',
                status='unhealthy',
                response_time_ms=0,
                error_rate=100,
                last_check=datetime.now(),
                dependencies=[],
                metadata={'error': str(e)}
            )
    
    def check_elasticsearch_health(self) -> ServiceHealth:
        """Check Elasticsearch cluster health"""
        
        try:
            es = Elasticsearch([self.elasticsearch_config.get('host', 'localhost:9200')])
            
            start_time = time.time()
            health = es.cluster.health()
            response_time = (time.time() - start_time) * 1000
            
            # Determine status
            es_status = health.get('status', 'red')
            if es_status == 'green':
                status = 'healthy'
            elif es_status == 'yellow':
                status = 'degraded'
            else:
                status = 'unhealthy'
            
            return ServiceHealth(
                service_name='elasticsearch',
                status=status,
                response_time_ms=response_time,
                error_rate=0.0 if status == 'healthy' else 10.0,
                last_check=datetime.now(),
                dependencies=[]
            )
            
        except Exception as e:
            return ServiceHealth(
                service_name='elasticsearch',
                status='unhealthy',
                response_time_ms=0,
                error_rate=100,
                last_check=datetime.now(),
                dependencies=[],
                metadata={'error': str(e)}
            )
    
    def check_redis_health(self) -> ServiceHealth:
        """Check Redis cluster health"""
        
        try:
            redis_client = redis.Redis(
                host=self.redis_config.get('host', 'localhost'),
                port=self.redis_config.get('port', 6379),
                decode_responses=True
            )
            
            start_time = time.time()
            result = redis_client.ping()
            response_time = (time.time() - start_time) * 1000
            
            return ServiceHealth(
                service_name='redis',
                status='healthy' if result else 'unhealthy',
                response_time_ms=response_time,
                error_rate=0.0 if result else 100.0,
                last_check=datetime.now(),
                dependencies=[]
            )
            
        except Exception as e:
            return ServiceHealth(
                service_name='redis',
                status='unhealthy',
                response_time_ms=0,
                error_rate=100,
                last_check=datetime.now(),
                dependencies=[],
                metadata={'error': str(e)}
            )
    
    def check_spark_health(self) -> ServiceHealth:
        """Check Spark cluster health"""
        
        try:
            # Check Spark Master and Workers
            # This would typically use Spark REST API or Spark UI
            
            # Mock health check
            return ServiceHealth(
                service_name='spark',
                status='healthy',
                response_time_ms=150,
                error_rate=0.0,
                last_check=datetime.now(),
                dependencies=['hdfs', 'yarn']
            )
            
        except Exception as e:
            return ServiceHealth(
                service_name='spark',
                status='unhealthy',
                response_time_ms=0,
                error_rate=100,
                last_check=datetime.now(),
                dependencies=['hdfs', 'yarn'],
                metadata={'error': str(e)}
            )
    
    def check_api_health(self) -> ServiceHealth:
        """Check AML API service health"""
        
        try:
            api_endpoint = "http://localhost:8000/health"
            
            start_time = time.time()
            response = requests.get(api_endpoint, timeout=10)
            response_time = (time.time() - start_time) * 1000
            
            if response.status_code == 200:
                status = 'healthy'
                error_rate = 0.0
            else:
                status = 'degraded'
                error_rate = 10.0
            
            return ServiceHealth(
                service_name='aml_api',
                status=status,
                response_time_ms=response_time,
                error_rate=error_rate,
                last_check=datetime.now(),
                dependencies=['cassandra', 'redis']
            )
            
        except Exception as e:
            return ServiceHealth(
                service_name='aml_api',
                status='unhealthy',
                response_time_ms=0,
                error_rate=100,
                last_check=datetime.now(),
                dependencies=['cassandra', 'redis'],
                metadata={'error': str(e)}
            )
    
    def create_health_alert(self, service_name: str, severity: str, message: str):
        """Create a new health alert"""
        
        alert = HealthAlert(
            alert_id=f"ALERT_{int(time.time())}_{service_name}",
            service_name=service_name,
            severity=severity,
            message=message,
            timestamp=datetime.now()
        )
        
        self.alert_history.append(alert)
        
        # Keep only recent alerts
        cutoff_time = datetime.now() - timedelta(days=7)
        self.alert_history = [alert for alert in self.alert_history 
                            if alert.timestamp > cutoff_time]
        
        # Send alert notifications
        if severity in ['critical', 'warning']:
            self.send_alert_notification(alert)
    
    def send_health_alert(self, health_status: Dict[str, Any]):
        """Send health alert notifications"""
        
        if health_status['overall_status'] != 'healthy':
            for alert_data in health_status.get('alerts', []):
                alert = HealthAlert(
                    alert_id=f"SYS_{int(time.time())}",
                    service_name=alert_data['service_name'],
                    severity=alert_data['severity'],
                    message=alert_data['message'],
                    timestamp=datetime.now()
                )
                self.send_alert_notification(alert)
    
    def send_alert_notification(self, alert: HealthAlert):
        """Send alert notification via email and other channels"""
        
        # Email notification
        if self.email_config.get('enabled', False):
            self.send_email_alert(alert)
        
        # Slack notification (if configured)
        if self.config.get('slack_webhook'):
            self.send_slack_alert(alert)
        
        # Log to system
        log_level = 'ERROR' if alert.severity == 'critical' else 'WARNING'
        print(f"[{log_level}] AML Health Alert: {alert.service_name} - {alert.message}")
    
    def send_email_alert(self, alert: HealthAlert):
        """Send email alert"""
        
        try:
            smtp_server = self.email_config.get('smtp_server', 'localhost')
            smtp_port = self.email_config.get('smtp_port', 587)
            username = self.email_config.get('username')
            password = self.email_config.get('password')
            to_addresses = self.email_config.get('alert_recipients', [])
            
            if not to_addresses:
                return
            
            msg = MimeMultipart()
            msg['From'] = username
            msg['To'] = ', '.join(to_addresses)
            msg['Subject'] = f"AML Platform Alert: {alert.service_name} ({alert.severity.upper()})"
            
            body = f"""
            AML Platform Health Alert
            
            Service: {alert.service_name}
            Severity: {alert.severity.upper()}
            Message: {alert.message}
            Timestamp: {alert.timestamp.isoformat()}
            
            This is an automated alert from the AML Platform monitoring system.
            Please investigate the issue and take appropriate action.
            
            Platform Status Dashboard: http://localhost:3000
            """
            
            msg.attach(MimeText(body, 'plain'))
            
            server = smtplib.SMTP(smtp_server, smtp_port)
            server.starttls()
            server.login(username, password)
            server.send_message(msg)
            server.quit()
            
        except Exception as e:
            print(f"Failed to send email alert: {e}")

class ModelMonitor:
    """Model performance monitoring"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.performance_history = []
    
    def get_recent_performance(self, days: int = 7) -> Dict[str, Any]:
        """Get model performance metrics for recent period"""
        
        # Mock performance data (would query actual metrics store)
        return {
            'accuracy': 0.89,
            'precision': 0.92,
            'recall': 0.87,
            'f1_score': 0.89,
            'false_positive_rate': 0.12,
            'model_drift_score': 0.15,
            'prediction_latency_ms': 45,
            'throughput_predictions_per_second': 250,
            'last_updated': datetime.now().isoformat()
        }
    
    def check_model_drift(self) -> Dict[str, Any]:
        """Check for model performance drift"""
        
        current_perf = self.get_recent_performance()
        baseline_perf = {
            'accuracy': 0.92,
            'precision': 0.94,
            'recall': 0.90,
            'f1_score': 0.92
        }
        
        drift_detected = False
        drift_score = 0.0
        
        for metric in ['accuracy', 'precision', 'recall', 'f1_score']:
            if metric in current_perf and metric in baseline_perf:
                metric_drift = abs(current_perf[metric] - baseline_perf[metric])
                drift_score += metric_drift
                
                if metric_drift > 0.05:  # 5% threshold
                    drift_detected = True
        
        drift_score = drift_score / 4  # Average drift
        
        return {
            'drift_detected': drift_detected,
            'drift_score': drift_score,
            'baseline_performance': baseline_perf,
            'current_performance': current_perf,
            'recommendation': 'retrain_model' if drift_detected else 'no_action'
        }

if __name__ == "__main__":
    # Example usage
    config = {
        'cassandra': {
            'cluster_ips': ['cassandra1:9042'],
            'username': 'cassandra',
            'password': 'cassandra'
        },
        'elasticsearch': {
            'host': 'elasticsearch:9200'
        },
        'redis': {
            'host': 'redis',
            'port': 6379
        },
        'kafka': {
            'bootstrap_servers': 'kafka:9092'
        },
        'email': {
            'enabled': False
        }
    }
    
    monitor = HealthMonitor(config)
    health_status = monitor.check_all_services()
    print(json.dumps(health_status, indent=2, default=str))
    
    model_monitor = ModelMonitor(config)
    drift_status = model_monitor.check_model_drift()
    print(json.dumps(drift_status, indent=2, default=str))