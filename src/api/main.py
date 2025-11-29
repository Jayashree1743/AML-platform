"""
AML Platform FastAPI Application
Comprehensive REST API and WebSocket endpoints for the AML transaction monitoring platform
"""

from fastapi import FastAPI, HTTPException, BackgroundTasks, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Dict, List, Any, Optional, Union
from datetime import datetime, timedelta
import asyncio
import json
import uuid
from contextlib import asynccontextmanager

from src.models.data_models import Transaction, Alert, Case, Party, RiskLevel, AlertStatus
from src.ml.aml_models import AMLAnomalyDetector, FeatureEngineering
from src.rules.rule_engine import RuleEngine, RuleType, RuleSeverity

# ==============================================
# PYDANTIC MODELS FOR API
# ==============================================

class TransactionRequest(BaseModel):
    """Transaction data for processing"""
    transaction_id: str = Field(..., description="Unique transaction identifier")
    transaction_type: str = Field(..., description="Type of transaction")
    amount: float = Field(..., description="Transaction amount")
    currency: str = Field(..., description="Currency code (ISO 4217)")
    timestamp: datetime = Field(..., description="Transaction timestamp")
    source_account: str = Field(..., description="Source account identifier")
    destination_account: str = Field(..., description="Destination account identifier")
    
    # Party information
    source_party: Dict[str, Any] = Field(..., description="Source party details")
    destination_party: Dict[str, Any] = Field(..., description="Destination party details")
    
    # Optional fields
    description: Optional[str] = Field(None, description="Transaction description")
    reference_number: Optional[str] = Field(None, description="Reference number")
    location: Optional[Dict[str, Any]] = Field(None, description="Geographic location")

class AlertResponse(BaseModel):
    """Alert response model"""
    alert_id: str
    transaction_id: str
    alert_type: str
    risk_level: str
    confidence_score: float
    triggered_rules: List[str]
    status: str
    created_at: datetime
    assigned_to: Optional[str] = None

class CaseRequest(BaseModel):
    """Case creation request"""
    title: str = Field(..., description="Case title")
    description: str = Field(..., description="Case description")
    primary_alert_id: str = Field(..., description="Primary alert ID")
    priority: str = Field(..., description="Risk priority")
    involved_parties: Optional[List[str]] = Field(default_factory=list)
    involved_transactions: Optional[List[str]] = Field(default_factory=list)

class CaseResponse(BaseModel):
    """Case response model"""
    case_id: str
    title: str
    description: str
    priority: str
    status: str
    primary_alert_id: str
    assigned_to: Optional[str]
    created_at: datetime
    updated_at: datetime
    sla_status: str

class ModelPredictionRequest(BaseModel):
    """Model prediction request"""
    transactions: List[Dict[str, Any]]

class RuleRequest(BaseModel):
    """Rule creation request"""
    rule_id: str
    name: str
    rule_type: str
    description: str
    conditions: List[Dict[str, Any]]
    severity: str
    base_score: Optional[float] = 0.5
    weight: Optional[float] = 1.0

class HealthResponse(BaseModel):
    """Health check response"""
    status: str
    timestamp: datetime
    version: str
    services: Dict[str, str]
    uptime_seconds: float

# ==============================================
# GLOBAL VARIABLES AND CONFIGURATION
# ==============================================

# Initialize FastAPI app
app = FastAPI(
    title="AML Transaction Monitoring API",
    description="Real-time Anti-Money Laundering transaction monitoring platform",
    version="1.0.0",
    docs_url="/api/docs",
    redoc_url="/api/redoc"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Global services (would be initialized properly in production)
rule_engine = None
anomaly_detector = None
websocket_connections: List[WebSocket] = []

# ==============================================
# LIFECYCLE MANAGEMENT
# ==============================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifecycle management"""
    global rule_engine, anomaly_detector
    
    # Startup
    print("Starting AML Platform API...")
    
    # Initialize services
    config = {
        'contamination_rate': 0.05,
        'version': '1.0.0',
        'alert_threshold': 0.7
    }
    
    rule_engine = RuleEngine(config)
    anomaly_detector = AMLAnomalyDetector(config)
    
    print("AML Platform API started successfully")
    
    yield
    
    # Shutdown
    print("Shutting down AML Platform API...")
    # Cleanup connections, save state, etc.

app.router.lifespan_context = lifespan

# ==============================================
# WEBSOCKET MANAGER
# ==============================================

class ConnectionManager:
    """WebSocket connection manager for real-time updates"""
    
    def __init__(self):
        self.active_connections: List[WebSocket] = []
    
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
    
    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)
    
    async def broadcast(self, message: Dict[str, Any]):
        """Broadcast message to all connected clients"""
        if self.active_connections:
            await asyncio.gather(
                *[connection.send_text(json.dumps(message)) for connection in self.active_connections],
                return_exceptions=True
            )

manager = ConnectionManager()

# ==============================================
# API ENDPOINTS
# ==============================================

@app.get("/")
async def root():
    """Root endpoint with API information"""
    return {
        "service": "AML Transaction Monitoring Platform",
        "version": "1.0.0",
        "status": "running",
        "timestamp": datetime.now().isoformat(),
        "endpoints": {
            "health": "/health",
            "transactions": "/api/v1/transactions/process",
            "alerts": "/api/v1/alerts",
            "cases": "/api/v1/cases",
            "models": "/api/v1/models",
            "rules": "/api/v1/rules",
            "docs": "/api/docs"
        }
    }

@app.get("/health", response_model=HealthResponse)
async def health_check():
    """Health check endpoint"""
    
    # Check service status
    services = {
        "rule_engine": "healthy" if rule_engine else "unhealthy",
        "anomaly_detector": "healthy" if anomaly_detector else "unhealthy",
        "database": "healthy",  # Would check actual database
        "kafka": "healthy",     # Would check Kafka connectivity
        "elasticsearch": "healthy"  # Would check ES connectivity
    }
    
    # Determine overall status
    overall_status = "healthy" if all(status == "healthy" for status in services.values()) else "degraded"
    
    return HealthResponse(
        status=overall_status,
        timestamp=datetime.now(),
        version="1.0.0",
        services=services,
        uptime_seconds=3600.0  # Would calculate actual uptime
    )

# ==============================================
# TRANSACTION PROCESSING ENDPOINTS
# ==============================================

@app.post("/api/v1/transactions/process")
async def process_transaction(transaction_request: TransactionRequest):
    """Process a single transaction through AML detection pipeline"""
    
    try:
        # Convert to internal transaction model
        transaction = Transaction(
            transaction_id=transaction_request.transaction_id,
            transaction_type=transaction_request.transaction_type,
            amount=transaction_request.amount,
            currency=transaction_request.currency,
            timestamp=transaction_request.timestamp,
            source_account=transaction_request.source_account,
            destination_account=transaction_request.destination_account,
            source_party=Party(**transaction_request.source_party),
            destination_party=Party(**transaction_request.destination_party),
            description=transaction_request.description,
            reference_number=transaction_request.reference_number,
            location=transaction_request.location
        )
        
        # Apply rule engine
        rule_results = rule_engine.evaluate_transaction(transaction)
        
        # Apply ML anomaly detection (convert to DataFrame format)
        # This would be properly integrated in production
        ml_results = {
            'anomaly_prediction': 0,
            'anomaly_score': 0.3,
            'risk_level': 'medium'
        }
        
        # Combine results
        combined_result = {
            'transaction_id': transaction.transaction_id,
            'rule_evaluation': rule_results,
            'ml_prediction': ml_results,
            'final_risk_level': rule_results['risk_level'],
            'confidence_score': max(rule_results['confidence_score'], ml_results['anomaly_score']),
            'requires_alert': rule_results['requires_alert'],
            'processing_timestamp': datetime.now().isoformat()
        }
        
        # Send real-time update via WebSocket
        if combined_result['requires_alert']:
            await manager.broadcast({
                'type': 'new_alert',
                'data': combined_result
            })
        
        return {
            'success': True,
            'data': combined_result,
            'processing_time_ms': 150  # Would measure actual processing time
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Transaction processing failed: {str(e)}")

@app.post("/api/v1/transactions/batch-process")
async def process_transaction_batch(
    transactions: List[TransactionRequest],
    background_tasks: BackgroundTasks
):
    """Process multiple transactions in batch"""
    
    # Add to background processing queue
    background_tasks.add_task(process_batch_transactions, transactions)
    
    return {
        'success': True,
        'message': f'Batch processing initiated for {len(transactions)} transactions',
        'batch_id': str(uuid.uuid4())
    }

async def process_batch_transactions(transactions: List[TransactionRequest]):
    """Background task for batch processing"""
    
    results = []
    
    for transaction_request in transactions:
        try:
            # Process each transaction (simplified)
            result = await process_transaction(transaction_request)
            results.append(result)
            
            # Send progress updates via WebSocket
            await manager.broadcast({
                'type': 'batch_progress',
                'data': {
                    'processed': len(results),
                    'total': len(transactions),
                    'progress_percent': len(results) / len(transactions) * 100
                }
            })
            
        except Exception as e:
            print(f"Error processing transaction: {e}")
    
    # Send batch completion notification
    await manager.broadcast({
        'type': 'batch_complete',
        'data': {
            'total_processed': len(results),
            'total_requested': len(transactions),
            'success_rate': len(results) / len(transactions) * 100
        }
    })

@app.get("/api/v1/transactions/{transaction_id}")
async def get_transaction_status(transaction_id: str):
    """Get transaction processing status and results"""
    
    # This would query the actual database in production
    return {
        'transaction_id': transaction_id,
        'status': 'processed',
        'risk_level': 'medium',
        'confidence_score': 0.75,
        'triggered_rules': ['HIGH_AMOUNT_001', 'CROSS_BORDER_001'],
        'processing_timestamp': datetime.now().isoformat()
    }

# ==============================================
# ALERT MANAGEMENT ENDPOINTS
# ==============================================

@app.get("/api/v1/alerts", response_model=List[AlertResponse])
async def get_alerts(
    status: Optional[str] = None,
    risk_level: Optional[str] = None,
    limit: int = 100,
    offset: int = 0
):
    """Get alerts with filtering options"""
    
    # This would query the actual database in production
    mock_alerts = [
        AlertResponse(
            alert_id="ALT_20231129154222001",
            transaction_id="TXN_20231129154222001",
            alert_type="high_amount",
            risk_level="high",
            confidence_score=0.85,
            triggered_rules=["HIGH_AMOUNT_001"],
            status="open",
            created_at=datetime.now() - timedelta(minutes=30)
        ),
        AlertResponse(
            alert_id="ALT_20231129154222002",
            transaction_id="TXN_20231129154222002",
            alert_type="velocity",
            risk_level="critical",
            confidence_score=0.95,
            triggered_rules=["VELOCITY_001", "SMURFING_001"],
            status="open",
            created_at=datetime.now() - timedelta(minutes=15)
        )
    ]
    
    # Apply filters
    filtered_alerts = mock_alerts
    
    if status:
        filtered_alerts = [alert for alert in filtered_alerts if alert.status == status]
    
    if risk_level:
        filtered_alerts = [alert for alert in filtered_alerts if alert.risk_level == risk_level]
    
    # Apply pagination
    return filtered_alerts[offset:offset + limit]

@app.get("/api/v1/alerts/{alert_id}")
async def get_alert_details(alert_id: str):
    """Get detailed information about a specific alert"""
    
    # Mock alert details
    return {
        'alert_id': alert_id,
        'transaction_id': 'TXN_20231129154222001',
        'alert_type': 'high_amount',
        'risk_level': 'high',
        'confidence_score': 0.85,
        'triggered_rules': ['HIGH_AMOUNT_001'],
        'status': 'open',
        'created_at': datetime.now().isoformat(),
        'assigned_to': None,
        'investigation_notes': [],
        'related_alerts': [],
        'compliance_tags': ['large_transaction', 'reporting_required']
    }

@app.put("/api/v1/alerts/{alert_id}/assign")
async def assign_alert(alert_id: str, analyst_id: str):
    """Assign alert to an analyst"""
    
    return {
        'success': True,
        'alert_id': alert_id,
        'assigned_to': analyst_id,
        'assigned_at': datetime.now().isoformat()
    }

@app.put("/api/v1/alerts/{alert_id}/status")
async def update_alert_status(alert_id: str, status: str, notes: Optional[str] = None):
    """Update alert status"""
    
    return {
        'success': True,
        'alert_id': alert_id,
        'status': status,
        'notes': notes,
        'updated_at': datetime.now().isoformat()
    }

# ==============================================
# CASE MANAGEMENT ENDPOINTS
# ==============================================

@app.post("/api/v1/cases", response_model=CaseResponse)
async def create_case(case_request: CaseRequest):
    """Create a new investigation case"""
    
    case_id = f"CASE_{datetime.now().strftime('%Y%m%d%H%M%S')}_{str(uuid.uuid4())[:8].upper()}"
    
    case_response = CaseResponse(
        case_id=case_id,
        title=case_request.title,
        description=case_request.description,
        priority=case_request.priority,
        status="open",
        primary_alert_id=case_request.primary_alert_id,
        assigned_to=None,
        created_at=datetime.now(),
        updated_at=datetime.now(),
        sla_status="on_track"
    )
    
    return case_response

@app.get("/api/v1/cases", response_model=List[CaseResponse])
async def get_cases(
    status: Optional[str] = None,
    priority: Optional[str] = None,
    assigned_to: Optional[str] = None,
    limit: int = 50,
    offset: int = 0
):
    """Get cases with filtering"""
    
    # Mock cases data
    mock_cases = [
        CaseResponse(
            case_id="CASE_20231129154222001",
            title="High Value Wire Transfer Investigation",
            description="Investigation of suspicious wire transfer patterns",
            priority="high",
            status="in_progress",
            primary_alert_id="ALT_20231129154222001",
            assigned_to="analyst_001",
            created_at=datetime.now() - timedelta(hours=2),
            updated_at=datetime.now() - timedelta(minutes=30),
            sla_status="on_track"
        )
    ]
    
    return mock_cases[offset:offset + limit]

@app.get("/api/v1/cases/{case_id}")
async def get_case_details(case_id: str):
    """Get detailed case information"""
    
    return {
        'case_id': case_id,
        'title': 'High Value Wire Transfer Investigation',
        'description': 'Investigation of suspicious wire transfer patterns',
        'priority': 'high',
        'status': 'in_progress',
        'primary_alert_id': 'ALT_20231129154222001',
        'assigned_to': 'analyst_001',
        'created_at': datetime.now().isoformat(),
        'updated_at': datetime.now().isoformat(),
        'due_date': (datetime.now() + timedelta(days=2)).isoformat(),
        'involved_parties': ['ENT_12345', 'ENT_67890'],
        'involved_transactions': ['TXN_20231129154222001', 'TXN_20231129154222002'],
        'sla_status': 'on_track',
        'escalation_level': 0,
        'investigation_timeline': [
            {
                'timestamp': datetime.now().isoformat(),
                'action': 'case_created',
                'user': 'system',
                'notes': 'Case created from alert ALT_20231129154222001'
            }
        ]
    }

# ==============================================
# MODEL MANAGEMENT ENDPOINTS
# ==============================================

@app.post("/api/v1/models/predict")
async def predict_anomalies(request: ModelPredictionRequest):
    """Run ML model prediction on transactions"""
    
    try:
        # Convert to DataFrame for ML processing
        import pandas as pd
        df = pd.DataFrame(request.transactions)
        
        # Run anomaly detection
        results = anomaly_detector.predict(df)
        
        return {
            'success': True,
            'model_version': anomaly_detector.model_version,
            'predictions': results['predictions'],
            'summary': results['summary'],
            'processing_timestamp': datetime.now().isoformat()
        }
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Model prediction failed: {str(e)}")

@app.get("/api/v1/models/status")
async def get_model_status():
    """Get ML model status and performance metrics"""
    
    return {
        'anomaly_detector': {
            'version': '1.0.0',
            'status': 'active',
            'last_training': (datetime.now() - timedelta(days=1)).isoformat(),
            'accuracy': 0.89,
            'false_positive_rate': 0.12,
            'model_size_mb': 45.6
        },
        'graph_analyzer': {
            'version': '1.0.0',
            'status': 'active',
            'last_update': datetime.now().isoformat(),
            'nodes_analyzed': 125000,
            'edges_analyzed': 850000
        }
    }

@app.post("/api/v1/models/train")
async def train_models(background_tasks: BackgroundTasks):
    """Trigger model training"""
    
    background_tasks.add_task(run_model_training)
    
    return {
        'success': True,
        'message': 'Model training initiated',
        'training_id': str(uuid.uuid4())
    }

async def run_model_training():
    """Background task for model training"""
    
    try:
        # Update WebSocket clients about training progress
        await manager.broadcast({
            'type': 'model_training_started',
            'data': {
                'timestamp': datetime.now().isoformat(),
                'status': 'started'
            }
        })
        
        # Simulate training steps
        training_steps = [
            'loading_data', 'feature_engineering', 'training_model', 
            'validation', 'saving_model', 'deployment'
        ]
        
        for i, step in enumerate(training_steps):
            await asyncio.sleep(2)  # Simulate processing time
            
            await manager.broadcast({
                'type': 'model_training_progress',
                'data': {
                    'step': step,
                    'progress': (i + 1) / len(training_steps) * 100,
                    'status': 'in_progress'
                }
            })
        
        # Training completed
        await manager.broadcast({
            'type': 'model_training_completed',
            'data': {
                'timestamp': datetime.now().isoformat(),
                'status': 'completed',
                'model_version': '1.0.1'
            }
        })
        
    except Exception as e:
        await manager.broadcast({
            'type': 'model_training_failed',
            'data': {
                'timestamp': datetime.now().isoformat(),
                'status': 'failed',
                'error': str(e)
            }
        })

# ==============================================
# RULE MANAGEMENT ENDPOINTS
# ==============================================

@app.get("/api/v1/rules")
async def get_rules(
    rule_type: Optional[str] = None,
    severity: Optional[str] = None,
    enabled: Optional[bool] = None
):
    """Get all rules with optional filtering"""
    
    rules_data = rule_engine.export_rules()
    
    # Apply filters
    filtered_rules = rules_data['rules']
    
    if rule_type:
        filtered_rules = [rule for rule in filtered_rules if rule['rule_type'] == rule_type]
    
    if severity:
        filtered_rules = [rule for rule in filtered_rules if rule['severity'] == severity]
    
    if enabled is not None:
        filtered_rules = [rule for rule in filtered_rules if rule['enabled'] == enabled]
    
    return {
        'rules': filtered_rules,
        'total_rules': len(filtered_rules),
        'filter_applied': {
            'rule_type': rule_type,
            'severity': severity,
            'enabled': enabled
        }
    }

@app.post("/api/v1/rules", response_model=Dict[str, Any])
async def create_rule(rule_request: RuleRequest):
    """Create a new rule"""
    
    try:
        from src.rules.rule_engine import create_custom_rule
        
        new_rule = create_custom_rule(
            rule_id=rule_request.rule_id,
            name=rule_request.name,
            rule_type=rule_request.rule_type,
            conditions=rule_request.conditions,
            severity=rule_request.severity,
            description=rule_request.description,
            base_score=rule_request.base_score
        )
        
        # Set weight if provided
        if rule_request.weight:
            new_rule.weight = rule_request.weight
        
        rule_engine.add_rule(new_rule)
        
        return {
            'success': True,
            'message': f'Rule {rule_request.rule_id} created successfully',
            'rule': new_rule.to_dict()
        }
        
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Rule creation failed: {str(e)}")

@app.put("/api/v1/rules/{rule_id}")
async def update_rule(rule_id: str, updates: Dict[str, Any]):
    """Update an existing rule"""
    
    success = rule_engine.update_rule(rule_id, updates)
    
    if not success:
        raise HTTPException(status_code=404, detail=f"Rule {rule_id} not found")
    
    return {
        'success': True,
        'message': f'Rule {rule_id} updated successfully'
    }

@app.delete("/api/v1/rules/{rule_id}")
async def delete_rule(rule_id: str):
    """Delete a rule"""
    
    if rule_id not in rule_engine.rules:
        raise HTTPException(status_code=404, detail=f"Rule {rule_id} not found")
    
    rule_engine.remove_rule(rule_id)
    
    return {
        'success': True,
        'message': f'Rule {rule_id} deleted successfully'
    }

@app.get("/api/v1/rules/statistics")
async def get_rule_statistics():
    """Get rule evaluation statistics"""
    
    return rule_engine.get_evaluation_statistics()

# ==============================================
# WEBSOCKET ENDPOINTS
# ==============================================

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time updates"""
    
    await manager.connect(websocket)
    
    try:
        while True:
            # Receive messages from client
            data = await websocket.receive_text()
            message = json.loads(data)
            
            # Handle different message types
            if message.get('type') == 'ping':
                await websocket.send_text(json.dumps({'type': 'pong'}))
            
    except WebSocketDisconnect:
        manager.disconnect(websocket)

# ==============================================
# MONITORING AND ANALYTICS ENDPOINTS
# ==============================================

@app.get("/api/v1/analytics/summary")
async def get_analytics_summary():
    """Get platform analytics summary"""
    
    return {
        'transaction_metrics': {
            'total_processed_24h': 45678,
            'avg_processing_time_ms': 127,
            'alerts_generated_24h': 234,
            'alert_rate_24h': 0.51
        },
        'case_metrics': {
            'active_cases': 45,
            'cases_resolved_24h': 12,
            'avg_resolution_time_hours': 8.5,
            'sla_compliance_rate': 0.94
        },
        'model_performance': {
            'accuracy': 0.89,
            'false_positive_rate': 0.12,
            'model_confidence': 0.87,
            'last_training': (datetime.now() - timedelta(days=1)).isoformat()
        },
        'system_health': {
            'uptime_percent': 99.97,
            'response_time_p95_ms': 250,
            'throughput_tps': 1250,
            'error_rate': 0.001
        }
    }

@app.get("/api/v1/analytics/trends")
async def get_analytics_trends(
    metric: str,
    period: str = "24h",
    granularity: str = "hour"
):
    """Get analytics trends data"""
    
    # Mock trend data
    base_time = datetime.now()
    periods = {
        "1h": 60,
        "6h": 360,
        "24h": 1440,
        "7d": 10080
    }
    
    points = periods.get(period, 1440)
    data = []
    
    for i in range(points):
        timestamp = base_time - timedelta(minutes=i)
        
        if metric == "transactions":
            value = np.random.poisson(25)
        elif metric == "alerts":
            value = np.random.poisson(2)
        elif metric == "cases":
            value = np.random.normal(0.5, 0.1)
        else:
            value = np.random.uniform(0, 1)
        
        data.append({
            'timestamp': timestamp.isoformat(),
            'value': value
        })
    
    return {
        'metric': metric,
        'period': period,
        'granularity': granularity,
        'data': data
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, reload=True)