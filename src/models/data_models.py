"""
AML Platform Core Data Models
Comprehensive data models for transaction monitoring, alerting, and compliance
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from datetime import datetime, timezone
from enum import Enum
import uuid

# ==============================================
# ENUMS AND CONSTANTS
# ==============================================

class TransactionType(Enum):
    """Transaction type classification"""
    WIRE_TRANSFER = "wire_transfer"
    ACH = "ach"
    CARD_PAYMENT = "card_payment"
    CASH_DEPOSIT = "cash_deposit"
    CHECK = "check"
    CRYPTO = "crypto"
    FOREIGN_EXCHANGE = "forex"
    INTERNATIONAL = "international"

class RiskLevel(Enum):
    """Risk level classification"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

class AlertStatus(Enum):
    """Alert status lifecycle"""
    OPEN = "open"
    IN_PROGRESS = "in_progress"
    ESCALATED = "escalated"
    RESOLVED = "resolved"
    FALSE_POSITIVE = "false_positive"
    CLOSED = "closed"

class EntityType(Enum):
    """Entity type for parties involved"""
    INDIVIDUAL = "individual"
    BUSINESS = "business"
    TRUST = "trust"
    CHARITY = "charity"
    SHELL_COMPANY = "shell_company"
    HIGH_RISK_JURISDICTION = "high_risk_jurisdiction"

# ==============================================
# CORE DATA MODELS
# ==============================================

@dataclass
class Party:
    """Entity/Party involved in transactions"""
    entity_id: str
    entity_type: EntityType
    name: str
    tax_id: Optional[str] = None
    country_of_residence: Optional[str] = None
    country_of_incorporation: Optional[str] = None
    risk_score: float = 0.0
    kyc_status: str = "pending"
    sanctions_screened: bool = False
    pep_status: bool = False
    watchlist_hits: List[Dict] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)
    
    def __post_init__(self):
        """Validate party data"""
        if not self.entity_id:
            raise ValueError("Entity ID is required")
        if not self.name:
            raise ValueError("Entity name is required")

@dataclass
class Transaction:
    """Core transaction model"""
    transaction_id: str
    transaction_type: TransactionType
    amount: float
    currency: str
    timestamp: datetime
    source_account: str
    destination_account: str
    source_party: Party
    destination_party: Party
    
    # Additional transaction details
    reference_number: Optional[str] = None
    description: Optional[str] = None
    channel: Optional[str] = None  # online, branch, atm, etc.
    location: Optional[Dict[str, Any]] = None  # geo coordinates, city, country
    
    # Cross-border information
    cross_border: bool = False
    jurisdictions: List[str] = field(default_factory=list)
    
    # Technical metadata
    source_system: Optional[str] = None
    batch_id: Optional[str] = None
    processing_time_ms: Optional[int] = None
    
    # AML-specific fields
    original_amount: Optional[float] = None
    original_currency: Optional[str] = None
    exchange_rate: Optional[float] = None
    fees: Optional[float] = None
    
    def __post_init__(self):
        """Validate transaction data"""
        if self.amount <= 0:
            raise ValueError("Transaction amount must be positive")
        if not self.currency or len(self.currency) != 3:
            raise ValueError("Valid currency code required (ISO 4217)")
        
        # Set cross-border flag
        if not self.cross_border and self.source_party and self.destination_party:
            source_country = getattr(self.source_party, 'country_of_residence', None)
            dest_country = getattr(self.destination_party, 'country_of_residence', None)
            if source_country and dest_country and source_country != dest_country:
                self.cross_border = True
                if source_country not in self.jurisdictions:
                    self.jurisdictions.append(source_country)
                if dest_country not in self.jurisdictions:
                    self.jurisdictions.append(dest_country)

@dataclass
class Alert:
    """AML Alert model"""
    alert_id: str
    transaction_id: str
    alert_type: str  # high_amount, velocity, cross_border, pattern, etc.
    risk_level: RiskLevel
    status: AlertStatus
    
    # Alert details
    score: float  # 0.0 to 1.0 confidence score
    triggered_rules: List[str] = field(default_factory=list)
    model_predictions: List[Dict] = field(default_factory=list)
    
    # Investigation tracking
    assigned_to: Optional[str] = None
    assigned_at: Optional[datetime] = None
    resolved_at: Optional[datetime] = None
    resolution_notes: Optional[str] = None
    
    # Compliance and audit
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    compliance_tags: List[str] = field(default_factory=list)
    
    # Case linkage
    case_id: Optional[str] = None
    
    def __post_init__(self):
        """Validate alert data"""
        if not 0.0 <= self.score <= 1.0:
            raise ValueError("Alert score must be between 0.0 and 1.0")
        if self.risk_level not in RiskLevel:
            raise ValueError("Invalid risk level")

@dataclass
class Case:
    """Investigation Case model"""
    case_id: str
    title: str
    description: str
    priority: RiskLevel
    status: AlertStatus
    
    # Case participants
    primary_alert_id: str
    related_alert_ids: List[str] = field(default_factory=list)
    involved_parties: List[str] = field(default_factory=list)
    involved_transactions: List[str] = field(default_factory=list)
    
    # Investigation workflow
    assigned_to: Optional[str] = None
    assigned_team: Optional[str] = None
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    due_date: Optional[datetime] = None
    
    # Case management
    sla_status: str = "on_track"
    escalation_level: int = 0
    resolution_summary: Optional[str] = None
    
    # Compliance
    regulatory_reporting_required: bool = False
    regulatory_report_submitted: Optional[datetime] = None
    
    def __post_init__(self):
        """Validate case data"""
        if not self.primary_alert_id:
            raise ValueError("Primary alert ID is required")
        if self.priority not in RiskLevel:
            raise ValueError("Invalid priority level")

@dataclass
class GraphEntity:
    """Graph node for network analysis"""
    entity_id: str
    entity_type: EntityType
    risk_score: float
    properties: Dict[str, Any] = field(default_factory=dict)
    
    # Graph relationships
    connections: List[str] = field(default_factory=list)
    edge_types: List[str] = field(default_factory=list)
    
    # Network analysis metrics
    centrality_score: float = 0.0
    page_rank_score: float = 0.0
    cluster_coefficient: float = 0.0
    
    def __post_init__(self):
        """Validate graph entity"""
        if not 0.0 <= self.risk_score <= 1.0:
            raise ValueError("Risk score must be between 0.0 and 1.0")

@dataclass
class ModelPrediction:
    """ML model prediction result"""
    prediction_id: str
    model_name: str
    model_version: str
    transaction_id: str
    
    # Prediction results
    prediction: Any  # actual prediction result
    probability: Optional[float] = None
    confidence_score: float = 0.0
    feature_importance: Dict[str, float] = field(default_factory=dict)
    
    # Model metadata
    prediction_time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    model_run_id: Optional[str] = None
    processing_time_ms: Optional[int] = None
    
    # Explainability
    explanation: Optional[Dict[str, Any]] = None
   SHAP_values: Optional[List[float]] = None

@dataclass
class AuditLog:
    """Comprehensive audit log entry"""
    log_id: str
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    user_id: str
    action: str  # create, update, view, delete, etc.
    resource_type: str  # transaction, alert, case, model, etc.
    resource_id: str
    
    # Action details
    details: Dict[str, Any] = field(default_factory=dict)
    old_values: Optional[Dict[str, Any]] = None
    new_values: Optional[Dict[str, Any]] = None
    
    # System context
    source_ip: Optional[str] = None
    user_agent: Optional[str] = None
    session_id: Optional[str] = None
    
    # Compliance
    compliance_relevant: bool = True
    retention_date: Optional[datetime] = None
    
    def __post_init__(self):
        """Validate audit log"""
        if not self.user_id:
            raise ValueError("User ID is required")
        if not self.action:
            raise ValueError("Action is required")
        if not self.resource_type:
            raise ValueError("Resource type is required")

@dataclass
class DataLineage:
    """Data lineage tracking"""
    lineage_id: str
    data_set_id: str
    source_system: str
    transformation_applied: List[str] = field(default_factory=list)
    
    # Lineage relationships
    parent_datasets: List[str] = field(default_factory=list)
    child_datasets: List[str] = field(default_factory=list)
    
    # Quality metrics
    records_count: int = 0
    data_quality_score: float = 1.0
    last_validated: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    
    # Compliance
    pii_classification: List[str] = field(default_factory=list)
    retention_policy: Optional[str] = None

# ==============================================
# UTILITY FUNCTIONS
# ==============================================

def generate_transaction_id() -> str:
    """Generate unique transaction ID"""
    return f"TXN_{datetime.now().strftime('%Y%m%d%H%M%S')}_{str(uuid.uuid4())[:8].upper()}"

def generate_alert_id() -> str:
    """Generate unique alert ID"""
    return f"ALT_{datetime.now().strftime('%Y%m%d%H%M%S')}_{str(uuid.uuid4())[:8].upper()}"

def generate_case_id() -> str:
    """Generate unique case ID"""
    return f"CASE_{datetime.now().strftime('%Y%m%d%H%M%S')}_{str(uuid.uuid4())[:8].upper()}"

def generate_entity_id() -> str:
    """Generate unique entity ID"""
    return f"ENT_{str(uuid.uuid4())[:16].upper()}"