"""
AML Rule Engine
Comprehensive rule-based detection system for Anti-Money Laundering compliance
"""

from typing import Dict, List, Any, Optional, Callable, Union
from datetime import datetime, timedelta
from dataclasses import dataclass, field
from enum import Enum
import json
import operator
from abc import ABC, abstractmethod

from src.models.data_models import Transaction, Party, Alert, RiskLevel, AlertStatus

class RuleType(Enum):
    """Types of AML rules"""
    AMOUNT_BASED = "amount_based"
    VELOCITY = "velocity"
    PATTERN = "pattern"
    GEOGRAPHIC = "geographic"
    ENTITY_BASED = "entity_based"
    NETWORK = "network"
    TEMPORAL = "temporal"

class RuleSeverity(Enum):
    """Rule severity levels"""
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"

@dataclass
class RuleCondition:
    """Individual condition within a rule"""
    field: str
    operator: str
    value: Any
    threshold: Optional[float] = None
    
    def evaluate(self, data: Dict[str, Any]) -> bool:
        """Evaluate condition against data"""
        
        # Get field value
        field_value = self._get_nested_value(data, self.field)
        
        if field_value is None:
            return False
        
        # Apply operator
        try:
            if self.operator == "gt":
                return float(field_value) > float(self.value)
            elif self.operator == "gte":
                return float(field_value) >= float(self.value)
            elif self.operator == "lt":
                return float(field_value) < float(self.value)
            elif self.operator == "lte":
                return float(field_value) <= float(self.value)
            elif self.operator == "eq":
                return field_value == self.value
            elif self.operator == "neq":
                return field_value != self.value
            elif self.operator == "in":
                return field_value in self.value
            elif self.operator == "contains":
                return str(self.value).lower() in str(field_value).lower()
            elif self.operator == "regex":
                import re
                return bool(re.search(str(self.value), str(field_value)))
            elif self.operator == "between":
                min_val, max_val = self.value if isinstance(self.value, (list, tuple)) else (self.value, self.value)
                return min_val <= float(field_value) <= max_val
            else:
                return False
        except (ValueError, TypeError):
            return False
    
    def _get_nested_value(self, data: Dict[str, Any], field_path: str) -> Any:
        """Get nested field value using dot notation"""
        parts = field_path.split('.')
        current = data
        
        for part in parts:
            if isinstance(current, dict) and part in current:
                current = current[part]
            else:
                return None
        
        return current

@dataclass
class AMLRule:
    """AML Rule definition"""
    rule_id: str
    name: str
    rule_type: RuleType
    description: str
    conditions: List[RuleCondition]
    severity: RuleSeverity
    enabled: bool = True
    
    # Rule scoring
    base_score: float = 0.5
    weight: float = 1.0
    
    # Rule metadata
    created_date: datetime = field(default_factory=datetime.now)
    updated_date: datetime = field(default_factory=datetime.now)
    compliance_tags: List[str] = field(default_factory=list)
    
    def evaluate(self, data: Dict[str, Any]) -> tuple[bool, float]:
        """Evaluate rule against data"""
        
        if not self.enabled:
            return False, 0.0
        
        # Evaluate all conditions (AND logic)
        condition_results = [condition.evaluate(data) for condition in self.conditions]
        rule_triggered = all(condition_results)
        
        # Calculate confidence score
        confidence = self.base_score * self.weight
        if rule_triggered:
            # Scale confidence based on condition strength
            passed_conditions = sum(condition_results)
            confidence *= (passed_conditions / len(condition_results))
        else:
            confidence = 0.0
        
        return rule_triggered, confidence
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert rule to dictionary for serialization"""
        return {
            'rule_id': self.rule_id,
            'name': self.name,
            'rule_type': self.rule_type.value,
            'description': self.description,
            'conditions': [
                {
                    'field': c.field,
                    'operator': c.operator,
                    'value': c.value
                } for c in self.conditions
            ],
            'severity': self.severity.value,
            'enabled': self.enabled,
            'base_score': self.base_score,
            'weight': self.weight,
            'compliance_tags': self.compliance_tags
        }

class RuleEngine:
    """Main AML Rule Engine"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.rules: Dict[str, AMLRule] = {}
        self.rule_cache = {}
        self.evaluation_history = []
        
        # Initialize built-in rules
        self._initialize_built_in_rules()
    
    def _initialize_built_in_rules(self):
        """Initialize built-in AML rules"""
        
        # High Amount Rule
        high_amount_rule = AMLRule(
            rule_id="HIGH_AMOUNT_001",
            name="High Value Transaction",
            rule_type=RuleType.AMOUNT_BASED,
            description="Detects transactions above high amount threshold",
            conditions=[
                RuleCondition("amount", "gte", 100000)  # $100K
            ],
            severity=RuleSeverity.HIGH,
            base_score=0.8,
            weight=1.5,
            compliance_tags=["large_transaction", "reporting_required"]
        )
        
        # Velocity Rule
        velocity_rule = AMLRule(
            rule_id="VELOCITY_001",
            name="High Velocity Transactions",
            rule_type=RuleType.VELOCITY,
            description="Detects unusual transaction velocity",
            conditions=[
                RuleCondition("velocity_score", "gte", 50)
            ],
            severity=RuleSeverity.MEDIUM,
            base_score=0.7,
            weight=1.2,
            compliance_tags=["velocity_check"]
        )
        
        # Cross Border Rule
        cross_border_rule = AMLRule(
            rule_id="CROSS_BORDER_001",
            name="Cross-Border Transaction",
            rule_type=RuleType.GEOGRAPHIC,
            description="Detects cross-border transactions",
            conditions=[
                RuleCondition("cross_border", "eq", True)
            ],
            severity=RuleSeverity.MEDIUM,
            base_score=0.6,
            weight=1.0,
            compliance_tags=["cross_border", "currency_reporting"]
        )
        
        # Smurfing Pattern Rule
        smurfing_rule = AMLRule(
            rule_id="SMURFING_001",
            name="Structured Transaction Pattern",
            rule_type=RuleType.PATTERN,
            description="Detects structuring/smurfing patterns",
            conditions=[
                RuleCondition("similar_amounts_count", "gte", 3),
                RuleCondition("amount_rounded_1000", "eq", 1),
                RuleCondition("time_window_hours", "lte", 90)
            ],
            severity=RuleSeverity.HIGH,
            base_score=0.9,
            weight=2.0,
            compliance_tags=["structuring", "smurfing", "bsa_reporting"]
        )
        
        # Shell Company Rule
        shell_company_rule = AMLRule(
            rule_id="SHELL_COMPANY_001",
            name="Shell Company Pattern",
            rule_type=RuleType.NETWORK,
            description="Detects shell company network patterns",
            conditions=[
                RuleCondition("shell_company_probability", "gte", 0.8),
                RuleCondition("network_centrality_score", "gte", 0.7)
            ],
            severity=RuleSeverity.CRITICAL,
            base_score=0.95,
            weight=2.5,
            compliance_tags=["shell_company", "beneficial_ownership", "high_risk"]
        )
        
        # High Risk Jurisdiction
        high_risk_jurisdiction_rule = AMLRule(
            rule_id="JURISDICTION_001",
            name="High Risk Jurisdiction",
            rule_type=RuleType.GEOGRAPHIC,
            description="Transactions involving high-risk jurisdictions",
            conditions=[
                RuleCondition("high_risk_jurisdiction", "eq", True)
            ],
            severity=RuleSeverity.HIGH,
            base_score=0.85,
            weight=1.8,
            compliance_tags=["high_risk_jurisdiction", "enhanced_due_diligence"]
        )
        
        # Sanctions Screening
        sanctions_rule = AMLRule(
            rule_id="SANCTIONS_001",
            name="Sanctions List Match",
            rule_type=RuleType.ENTITY_BASED,
            description="Entity matches sanctions or watchlist",
            conditions=[
                RuleCondition("sanctions_match", "eq", True)
            ],
            severity=RuleSeverity.CRITICAL,
            base_score=0.99,
            weight=3.0,
            compliance_tags=["sanctions", "ofac", "immediate_block"]
        )
        
        # Register all rules
        rules = [
            high_amount_rule,
            velocity_rule,
            cross_border_rule,
            smurfing_rule,
            shell_company_rule,
            high_risk_jurisdiction_rule,
            sanctions_rule
        ]
        
        for rule in rules:
            self.add_rule(rule)
    
    def add_rule(self, rule: AMLRule):
        """Add a rule to the engine"""
        self.rules[rule.rule_id] = rule
        print(f"Rule added: {rule.rule_id} - {rule.name}")
    
    def remove_rule(self, rule_id: str):
        """Remove a rule from the engine"""
        if rule_id in self.rules:
            del self.rules[rule_id]
            print(f"Rule removed: {rule_id}")
    
    def evaluate_transaction(self, transaction: Transaction, 
                           context_data: Dict[str, Any] = None) -> Dict[str, Any]:
        """Evaluate transaction against all rules"""
        
        # Prepare transaction data
        transaction_data = self._prepare_transaction_data(transaction)
        
        # Add context data if provided
        if context_data:
            transaction_data.update(context_data)
        
        # Evaluate all rules
        triggered_rules = []
        total_confidence = 0.0
        
        for rule_id, rule in self.rules.items():
            triggered, confidence = rule.evaluate(transaction_data)
            
            if triggered:
                triggered_rules.append({
                    'rule_id': rule.rule_id,
                    'name': rule.name,
                    'rule_type': rule.rule_type.value,
                    'severity': rule.severity.value,
                    'confidence': confidence,
                    'compliance_tags': rule.compliance_tags
                })
                total_confidence += confidence * rule.weight
        
        # Normalize confidence score
        if triggered_rules:
            total_weight = sum(rule.weight for rule in self.rules.values())
            normalized_confidence = min(total_confidence / max(total_weight, 1.0), 1.0)
        else:
            normalized_confidence = 0.0
        
        # Determine risk level
        risk_level = self._determine_risk_level(normalized_confidence, triggered_rules)
        
        result = {
            'transaction_id': transaction.transaction_id,
            'triggered_rules': triggered_rules,
            'total_rules_triggered': len(triggered_rules),
            'confidence_score': normalized_confidence,
            'risk_level': risk_level,
            'evaluation_timestamp': datetime.now().isoformat(),
            'requires_alert': normalized_confidence >= self.config.get('alert_threshold', 0.7)
        }
        
        # Log evaluation
        self.evaluation_history.append({
            'transaction_id': transaction.transaction_id,
            'rules_triggered': [rule['rule_id'] for rule in triggered_rules],
            'confidence': normalized_confidence,
            'timestamp': datetime.now()
        })
        
        return result
    
    def evaluate_batch(self, transactions: List[Transaction], 
                      batch_context: Dict[str, Any] = None) -> List[Dict[str, Any]]:
        """Evaluate multiple transactions in batch"""
        
        results = []
        for transaction in transactions:
            context = batch_context.copy() if batch_context else {}
            
            # Add batch-level context (velocity, frequency, etc.)
            if batch_context:
                context.update(batch_context)
            
            result = self.evaluate_transaction(transaction, context)
            results.append(result)
        
        return results
    
    def _prepare_transaction_data(self, transaction: Transaction) -> Dict[str, Any]:
        """Convert Transaction object to dictionary for rule evaluation"""
        
        data = {
            'transaction_id': transaction.transaction_id,
            'amount': transaction.amount,
            'currency': transaction.currency,
            'transaction_type': transaction.transaction_type.value,
            'timestamp': transaction.timestamp.isoformat(),
            'cross_border': transaction.cross_border,
            'jurisdictions': transaction.jurisdictions,
            'source_country': getattr(transaction.source_party, 'country_of_residence', None),
            'dest_country': getattr(transaction.destination_party, 'country_of_residence', None),
            'source_risk_score': getattr(transaction.source_party, 'risk_score', 0.0),
            'dest_risk_score': getattr(transaction.destination_party, 'risk_score', 0.0),
            'sanctions_match': getattr(transaction.source_party, 'sanctions_screened', False),
        }
        
        # Add any additional context from metadata
        if hasattr(transaction, 'metadata') and transaction.metadata:
            data.update(transaction.metadata)
        
        return data
    
    def _determine_risk_level(self, confidence_score: float, 
                            triggered_rules: List[Dict[str, Any]]) -> str:
        """Determine risk level based on confidence and rules triggered"""
        
        # Check for critical rules
        critical_rules = [rule for rule in triggered_rules if rule['severity'] == 'critical']
        if critical_rules:
            return 'critical'
        
        # Check for high confidence
        if confidence_score >= 0.9:
            return 'high'
        elif confidence_score >= 0.7:
            return 'high'
        elif confidence_score >= 0.5:
            return 'medium'
        else:
            return 'low'
    
    def get_rules_by_type(self, rule_type: RuleType) -> List[AMLRule]:
        """Get all rules of a specific type"""
        return [rule for rule in self.rules.values() if rule.rule_type == rule_type]
    
    def get_rules_by_severity(self, severity: RuleSeverity) -> List[AMLRule]:
        """Get all rules of a specific severity"""
        return [rule for rule in self.rules.values() if rule.severity == severity]
    
    def update_rule(self, rule_id: str, updates: Dict[str, Any]) -> bool:
        """Update an existing rule"""
        
        if rule_id not in self.rules:
            return False
        
        rule = self.rules[rule_id]
        
        # Apply updates
        for field, value in updates.items():
            if hasattr(rule, field):
                setattr(rule, field, value)
        
        rule.updated_date = datetime.now()
        return True
    
    def export_rules(self) -> Dict[str, Any]:
        """Export all rules to JSON format"""
        
        return {
            'rules': [rule.to_dict() for rule in self.rules.values()],
            'export_timestamp': datetime.now().isoformat(),
            'total_rules': len(self.rules)
        }
    
    def import_rules(self, rules_data: Dict[str, Any]) -> bool:
        """Import rules from JSON format"""
        
        try:
            for rule_dict in rules_data.get('rules', []):
                conditions = [
                    RuleCondition(
                        field=cond['field'],
                        operator=cond['operator'],
                        value=cond['value']
                    ) for cond in rule_dict['conditions']
                ]
                
                rule = AMLRule(
                    rule_id=rule_dict['rule_id'],
                    name=rule_dict['name'],
                    rule_type=RuleType(rule_dict['rule_type']),
                    description=rule_dict['description'],
                    conditions=conditions,
                    severity=RuleSeverity(rule_dict['severity']),
                    enabled=rule_dict.get('enabled', True),
                    base_score=rule_dict.get('base_score', 0.5),
                    weight=rule_dict.get('weight', 1.0),
                    compliance_tags=rule_dict.get('compliance_tags', [])
                )
                
                self.add_rule(rule)
            
            return True
            
        except Exception as e:
            print(f"Error importing rules: {e}")
            return False
    
    def get_evaluation_statistics(self) -> Dict[str, Any]:
        """Get rule evaluation statistics"""
        
        if not self.evaluation_history:
            return {'total_evaluations': 0}
        
        recent_evaluations = [
            eval_data for eval_data in self.evaluation_history
            if eval_data['timestamp'] > datetime.now() - timedelta(days=30)
        ]
        
        # Rule trigger frequency
        rule_triggers = {}
        for eval_data in recent_evaluations:
            for rule_id in eval_data['rules_triggered']:
                rule_triggers[rule_id] = rule_triggers.get(rule_id, 0) + 1
        
        # Average confidence scores
        confidence_scores = [eval_data['confidence'] for eval_data in recent_evaluations]
        avg_confidence = sum(confidence_scores) / len(confidence_scores) if confidence_scores else 0
        
        return {
            'total_evaluations': len(recent_evaluations),
            'rules_triggered_total': sum(rule_triggers.values()),
            'average_confidence_score': avg_confidence,
            'rule_trigger_frequency': rule_triggers,
            'top_triggered_rules': sorted(rule_triggers.items(), key=lambda x: x[1], reverse=True)[:10]
        }

# Dynamic rule creation helper
def create_custom_rule(rule_id: str, name: str, rule_type: str, 
                     conditions: List[Dict[str, Any]], severity: str,
                     description: str = "", base_score: float = 0.5) -> AMLRule:
    """Helper function to create custom rules"""
    
    rule_conditions = [
        RuleCondition(
            field=cond['field'],
            operator=cond['operator'],
            value=cond['value']
        ) for cond in conditions
    ]
    
    return AMLRule(
        rule_id=rule_id,
        name=name,
        rule_type=RuleType(rule_type),
        description=description,
        conditions=rule_conditions,
        severity=RuleSeverity(severity),
        base_score=base_score
    )

if __name__ == "__main__":
    # Example usage
    config = {
        'alert_threshold': 0.7,
        'max_rules_per_transaction': 20
    }
    
    # Initialize rule engine
    rule_engine = RuleEngine(config)
    
    # Add custom rule
    custom_rule = create_custom_rule(
        rule_id="CUSTOM_001",
        name="Custom High Risk Pattern",
        rule_type="pattern",
        conditions=[
            {"field": "amount", "operator": "between", "value": [5000, 9999]},
            {"field": "cross_border", "operator": "eq", "value": True}
        ],
        severity="high",
        description="Custom rule for specific pattern detection"
    )
    
    rule_engine.add_rule(custom_rule)
    
    # Export rules
    rules_export = rule_engine.export_rules()
    print(f"Exported {rules_export['total_rules']} rules")
    
    # Get statistics
    stats = rule_engine.get_evaluation_statistics()
    print(f"Evaluation statistics: {stats}")