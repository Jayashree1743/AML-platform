"""
AML Machine Learning Models
Comprehensive ML pipeline for transaction anomaly detection and pattern recognition
"""

import numpy as np
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Any, Optional
import pickle
import json
from dataclasses import dataclass

from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.model_selection import train_test_split, cross_val_score
from sklearn.metrics import classification_report, roc_auc_score, precision_recall_curve
import xgboost as xgb
from sklearn.cluster import DBSCAN
import lightgbm as lgb

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import pyspark.sql.functions as F

import mlflow
import mlflow.sklearn
from mlflow.models import infer_signature

@dataclass
class ModelMetrics:
    """Model performance metrics"""
    accuracy: float
    precision: float
    recall: float
    f1_score: float
    auc_roc: float
    false_positive_rate: float
    model_version: str
    training_date: datetime
    feature_importance: Dict[str, float]

class FeatureEngineering:
    """Feature engineering pipeline for AML transactions"""
    
    @staticmethod
    def create_transaction_features(df: pd.DataFrame) -> pd.DataFrame:
        """Create comprehensive feature set for AML detection"""
        
        # Time-based features
        df['hour_of_day'] = df['timestamp'].dt.hour
        df['day_of_week'] = df['timestamp'].dt.dayofweek
        df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
        df['is_business_hours'] = ((df['hour_of_day'] >= 9) & (df['hour_of_day'] <= 17)).astype(int)
        df['is_late_night'] = ((df['hour_of_day'] >= 22) | (df['hour_of_day'] <= 6)).astype(int)
        
        # Amount-based features
        df['log_amount'] = np.log1p(df['amount'])
        df['amount_zscore'] = (df['amount'] - df['amount'].mean()) / df['amount'].std()
        df['amount_rounded'] = ((df['amount'] % 100) == 0).astype(int)  # Suspicious rounding
        
        # Cross-border features
        df['cross_border'] = df['source_country'] != df['dest_country']
        df['cross_border'] = df['cross_border'].astype(int)
        
        # Entity-based features
        df['source_risk_score'] = pd.to_numeric(df['source_risk_score'], errors='coerce').fillna(0)
        df['dest_risk_score'] = pd.to_numeric(df['dest_risk_score'], errors='coerce').fillna(0)
        
        # Create interaction features
        df['risk_amount_interaction'] = df['amount'] * (df['source_risk_score'] + df['dest_risk_score'])
        df['cross_border_amount'] = df['cross_border'] * df['amount']
        
        return df
    
    @staticmethod
    def create_velocity_features(df: pd.DataFrame, 
                               lookback_window_hours: int = 24) -> pd.DataFrame:
        """Create velocity and frequency-based features"""
        
        df_sorted = df.sort_values('timestamp')
        
        # Transaction frequency per entity
        df_sorted['source_txn_count_1h'] = (
            df_sorted.groupby(['source_entity_id'])['timestamp']
            .rolling(window='1H', min_periods=1)
            .count()
            .reset_index(0, drop=True)
        )
        
        df_sorted['dest_txn_count_1h'] = (
            df_sorted.groupby(['dest_entity_id'])['timestamp']
            .rolling(window='1H', min_periods=1)
            .count()
            .reset_index(0, drop=True)
        )
        
        # Amount velocity
        df_sorted['source_amount_sum_1h'] = (
            df_sorted.groupby(['source_entity_id'])['amount']
            .rolling(window='1H', min_periods=1)
            .sum()
            .reset_index(0, drop=True)
        )
        
        df_sorted['dest_amount_sum_1h'] = (
            df_sorted.groupby(['dest_entity_id'])['amount']
            .rolling(window='1H', min_periods=1)
            .sum()
            .reset_index(0, drop=True)
        )
        
        # Unique counterparties
        df_sorted['source_unique_counterparties_1h'] = (
            df_sorted.groupby(['source_entity_id'])['dest_entity_id']
            .rolling(window='1H', min_periods=1)
            .nunique()
            .reset_index(0, drop=True)
        )
        
        # Velocity ratios
        df_sorted['velocity_ratio'] = (
            df_sorted['amount'] / df_sorted['source_amount_sum_1h'].clip(lower=1)
        )
        
        return df_sorted
    
    @staticmethod
    def create_pattern_features(df: pd.DataFrame, 
                              smurfing_window_days: int = 90) -> pd.DataFrame:
        """Create pattern-based features for smurfing detection"""
        
        # Sort by entity and timestamp
        df_sorted = df.sort_values(['source_entity_id', 'timestamp'])
        
        # Round amount patterns (smurfing detection)
        df_sorted['amount_rounded_100'] = (df_sorted['amount'] % 100 == 0).astype(int)
        df_sorted['amount_rounded_1000'] = (df_sorted['amount'] % 1000 == 0).astype(int)
        
        # Sequential amount pattern detection
        df_sorted['amount_increasing_seq'] = (
            df_sorted.groupby(['source_entity_id'])['amount']
            .diff().fillna(0) > 0
        ).astype(int)
        
        # Time between transactions
        df_sorted['time_since_last_txn'] = (
            df_sorted.groupby(['source_entity_id'])['timestamp']
            .diff().dt.total_seconds() / 3600  # Hours
        )
        
        # Similar amount detection (structuring)
        similar_amount_window = df_sorted['amount'].rolling(window=5, min_periods=1)
        df_sorted['similar_amounts_count'] = similar_amount_window.apply(
            lambda x: sum(abs(x.iloc[-1] - x) / x.iloc[-1] < 0.1) if len(x) > 1 else 0
        )
        
        return df_sorted

class AMLAnomalyDetector:
    """Main anomaly detection model for AML transactions"""
    
    def __init__(self, config: Dict[str, Any]):
        self.config = config
        self.scaler = StandardScaler()
        self.model = None
        self.feature_columns = []
        self.label_encoders = {}
        self.model_version = f"aml_anomaly_v{config.get('version', '1.0.0')}"
        
        # Initialize MLflow tracking
        mlflow.set_tracking_uri(config.get('mlflow_uri', 'http://mlflow:5000'))
        self.experiment_name = config.get('experiment_name', 'aml_anomaly_detection')
        
    def prepare_features(self, df: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray]:
        """Prepare features for model training/prediction"""
        
        # Create feature engineering
        feature_engineer = FeatureEngineering()
        df_features = feature_engineer.create_transaction_features(df)
        
        # Select feature columns
        feature_columns = [
            'amount', 'log_amount', 'amount_zscore', 'amount_rounded',
            'hour_of_day', 'day_of_week', 'is_weekend', 'is_business_hours', 'is_late_night',
            'cross_border', 'cross_border_amount',
            'source_risk_score', 'dest_risk_score', 'risk_amount_interaction',
            'source_txn_count_1h', 'dest_txn_count_1h', 'source_amount_sum_1h', 'dest_amount_sum_1h',
            'source_unique_counterparties_1h', 'velocity_ratio',
            'amount_rounded_100', 'amount_rounded_1000', 'similar_amounts_count',
            'time_since_last_txn'
        ]
        
        # Filter to available columns
        available_columns = [col for col in feature_columns if col in df_features.columns]
        self.feature_columns = available_columns
        
        X = df_features[available_columns].fillna(0)
        
        # Encode categorical variables
        categorical_columns = ['transaction_type', 'channel']
        for col in categorical_columns:
            if col in df_features.columns:
                if col not in self.label_encoders:
                    self.label_encoders[col] = LabelEncoder()
                    X[col] = self.label_encoders[col].fit_transform(df_features[col].astype(str))
                else:
                    X[col] = self.label_encoders[col].transform(df_features[col].astype(str))
        
        return X.values, np.zeros(len(X))  # Y will be 0 for unsupervised anomaly detection
    
    def train(self, training_data: pd.DataFrame) -> ModelMetrics:
        """Train the anomaly detection model"""
        
        print(f"Training AML Anomaly Detection Model v{self.model_version}")
        
        with mlflow.start_run(run_name=f"training_{self.model_version}"):
            # Prepare features
            X, _ = self.prepare_features(training_data)
            
            print(f"Training on {len(X)} samples with {X.shape[1]} features")
            
            # Scale features
            X_scaled = self.scaler.fit_transform(X)
            
            # Initialize and train Isolation Forest
            contamination_rate = self.config.get('contamination_rate', 0.05)  # 5% expected anomalies
            self.model = IsolationForest(
                contamination=contamination_rate,
                random_state=42,
                n_estimators=100,
                max_samples='auto',
                bootstrap=False,
                n_jobs=-1
            )
            
            # Train the model
            self.model.fit(X_scaled)
            
            # Get anomaly scores
            anomaly_scores = self.model.decision_function(X_scaled)
            predictions = self.model.predict(X_scaled)
            
            # Calculate metrics
            anomaly_rate = (predictions == -1).mean()
            print(f"Anomaly detection rate: {anomaly_rate:.3f}")
            
            # Feature importance (using permutation importance)
            feature_importance = self._calculate_feature_importance(X_scaled, X)
            
            # Create metrics
            metrics = ModelMetrics(
                accuracy=1.0 - anomaly_rate,  # Isolation Forest doesn't have traditional accuracy
                precision=0.0,  # No ground truth for unsupervised learning
                recall=anomaly_rate,
                f1_score=0.0,
                auc_roc=0.0,
                false_positive_rate=anomaly_rate,
                model_version=self.model_version,
                training_date=datetime.now(),
                feature_importance=feature_importance
            )
            
            # Log to MLflow
            self._log_training_metrics(metrics, X_scaled)
            
            # Save model
            self.save_model()
            
            return metrics
    
    def predict(self, transactions: pd.DataFrame) -> Dict[str, Any]:
        """Predict anomalies on new transactions"""
        
        if self.model is None:
            raise ValueError("Model must be trained before making predictions")
        
        # Prepare features
        X, _ = self.prepare_features(transactions)
        X_scaled = self.scaler.transform(X)
        
        # Get predictions and scores
        predictions = self.model.predict(X_scaled)
        anomaly_scores = self.model.decision_function(X_scaled)
        # Convert to probability-like scores (0-1, higher = more anomalous)
        prob_scores = (anomaly_scores - anomaly_scores.min()) / (anomaly_scores.max() - anomaly_scores.min())
        
        results = []
        for i in range(len(transactions)):
            result = {
                'transaction_id': transactions.iloc[i].get('transaction_id', f'txn_{i}'),
                'anomaly_prediction': 1 if predictions[i] == -1 else 0,
                'anomaly_score': float(1 - prob_scores[i]),  # Higher score = more anomalous
                'risk_level': self._determine_risk_level(1 - prob_scores[i]),
                'model_version': self.model_version
            }
            results.append(result)
        
        return {
            'predictions': results,
            'summary': {
                'total_transactions': len(transactions),
                'anomalies_detected': sum(p['anomaly_prediction'] for p in results),
                'anomaly_rate': sum(p['anomaly_prediction'] for p in results) / len(results),
                'high_risk_transactions': sum(1 for p in results if p['risk_level'] in ['high', 'critical'])
            }
        }
    
    def _calculate_feature_importance(self, X_scaled: np.ndarray, X_original: pd.DataFrame) -> Dict[str, float]:
        """Calculate feature importance using permutation method"""
        
        if len(self.feature_columns) == 0:
            return {}
        
        # Simple feature importance based on model score differences
        baseline_score = self.model.score_samples(X_scaled).mean()
        importance = {}
        
        for i, feature_name in enumerate(self.feature_columns):
            # Perturb the feature
            X_perturbed = X_scaled.copy()
            X_perturbed[:, i] = np.random.permutation(X_perturbed[:, i])
            
            # Calculate score difference
            perturbed_score = self.model.score_samples(X_perturbed).mean()
            importance[feature_name] = float(baseline_score - perturbed_score)
        
        # Normalize importance scores
        total_importance = sum(abs(v) for v in importance.values())
        if total_importance > 0:
            importance = {k: v/total_importance for k, v in importance.items()}
        
        return importance
    
    def _determine_risk_level(self, anomaly_score: float) -> str:
        """Determine risk level based on anomaly score"""
        
        if anomaly_score >= 0.9:
            return 'critical'
        elif anomaly_score >= 0.8:
            return 'high'
        elif anomaly_score >= 0.6:
            return 'medium'
        else:
            return 'low'
    
    def _log_training_metrics(self, metrics: ModelMetrics, X: np.ndarray):
        """Log training metrics to MLflow"""
        
        mlflow.log_param("model_type", "IsolationForest")
        mlflow.log_param("contamination_rate", self.config.get('contamination_rate', 0.05))
        mlflow.log_param("n_estimators", 100)
        mlflow.log_param("feature_count", len(self.feature_columns))
        mlflow.log_param("training_samples", len(X))
        
        mlflow.log_metric("anomaly_rate", metrics.recall)
        mlflow.log_metric("model_accuracy", metrics.accuracy)
        
        # Log feature importance
        for feature, importance in metrics.feature_importance.items():
            mlflow.log_param(f"feature_importance_{feature}", importance)
        
        # Log model version
        mlflow.set_tag("model_version", metrics.model_version)
        mlflow.set_tag("model_type", "AML_Anomaly_Detection")
    
    def save_model(self):
        """Save trained model and preprocessing components"""
        
        model_data = {
            'model': self.model,
            'scaler': self.scaler,
            'feature_columns': self.feature_columns,
            'label_encoders': self.label_encoders,
            'config': self.config
        }
        
        model_path = f"/models/{self.model_version}.pkl"
        with open(model_path, 'wb') as f:
            pickle.dump(model_data, f)
        
        # Log to MLflow
        with mlflow.start_run(run_name=f"save_model_{self.model_version}"):
            mlflow.log_artifact(model_path, "model_artifacts")
            mlflow.set_tag("model_version", self.model_version)
    
    def load_model(self, version: str = None):
        """Load trained model"""
        
        if version is None:
            version = self.model_version
        
        model_path = f"/models/{version}.pkl"
        with open(model_path, 'rb') as f:
            model_data = pickle.load(f)
        
        self.model = model_data['model']
        self.scaler = model_data['scaler']
        self.feature_columns = model_data['feature_columns']
        self.label_encoders = model_data['label_encoders']
        self.config = model_data['config']

class GraphAnalyzer:
    """Graph-based analysis for shell company detection"""
    
    def __init__(self, spark: SparkSession, config: Dict[str, Any]):
        self.spark = spark
        self.config = config
        self.graph_config = config.get('graph_analysis', {})
    
    def analyze_network_patterns(self, transactions_df) -> pd.DataFrame:
        """Analyze network patterns for suspicious connections"""
        
        # Create entity relationship graph
        entity_graph = self.spark.sql("""
            SELECT 
                source_entity_id as entity_id,
                dest_entity_id as connected_entity,
                COUNT(*) as connection_strength,
                SUM(amount) as total_amount,
                AVG(amount) as avg_amount,
                COUNT(DISTINCT transaction_type) as transaction_types
            FROM transactions
            GROUP BY source_entity_id, dest_entity_id
        """)
        
        # Calculate network metrics using GraphX
        network_metrics = entity_graph.rdd.mapPartitions(self._calculate_network_metrics)
        
        # Convert back to DataFrame
        network_metrics_df = self.spark.createDataFrame(network_metrics)
        
        # Identify shell companies based on network patterns
        shell_company_indicators = self.spark.sql("""
            SELECT 
                entity_id,
                -- Shell company indicators
                CASE 
                    WHEN connection_strength < 3 AND transaction_types = 1 
                    THEN 1.0  -- High probability shell company
                    WHEN connection_strength < 5 
                    THEN 0.7  -- Medium probability
                    ELSE 0.1  -- Low probability
                END as shell_company_probability,
                
                -- Network centrality scores
                in_degree + out_degree as total_connections,
                CASE 
                    WHEN (in_degree + out_degree) > 20 THEN 0.9
                    WHEN (in_degree + out_degree) > 10 THEN 0.7
                    WHEN (in_degree + out_degree) > 5 THEN 0.5
                    ELSE 0.2
                END as network_centrality_score
                
            FROM network_metrics
        """)
        
        return shell_company_indicators.toPandas()
    
    def _calculate_network_metrics(self, partition):
        """Calculate network metrics for each partition"""
        
        from collections import defaultdict, Counter
        
        # This is a simplified implementation
        # In practice, you'd use GraphX for proper network analysis
        
        entity_connections = defaultdict(list)
        
        for row in partition:
            source = row['entity_id']
            target = row['connected_entity']
            strength = row['connection_strength']
            
            entity_connections[source].append((target, strength))
            entity_connections[target].append((source, strength))
        
        for entity, connections in entity_connections.items():
            # Calculate basic network metrics
            in_degree = len(connections)
            out_degree = len(connections)  # Simplified
            
            # Network density and clustering
            total_possible_connections = len(entity_connections)
            actual_connections = len(set([conn[0] for conn in connections]))
            network_density = actual_connections / max(total_possible_connections, 1)
            
            yield {
                'entity_id': entity,
                'in_degree': in_degree,
                'out_degree': out_degree,
                'network_density': network_density,
                'clustering_coefficient': 0.5  # Placeholder
            }

def create_sample_training_data() -> pd.DataFrame:
    """Create sample training data for model development"""
    
    np.random.seed(42)
    n_samples = 10000
    
    # Generate sample transaction data
    data = {
        'transaction_id': [f'TXN_{i:06d}' for i in range(n_samples)],
        'amount': np.random.lognormal(8, 2, n_samples),
        'timestamp': pd.date_range('2023-01-01', periods=n_samples, freq='5T'),
        'source_entity_id': [f'ENT_{i:04d}' for i in np.random.randint(1, 1000, n_samples)],
        'dest_entity_id': [f'ENT_{i:04d}' for i in np.random.randint(1, 1000, n_samples)],
        'transaction_type': np.random.choice(['wire', 'ach', 'card', 'cash'], n_samples),
        'source_country': np.random.choice(['US', 'UK', 'SG', 'HK', 'CH'], n_samples),
        'dest_country': np.random.choice(['US', 'UK', 'SG', 'HK', 'CH'], n_samples),
        'source_risk_score': np.random.uniform(0, 1, n_samples),
        'dest_risk_score': np.random.uniform(0, 1, n_samples),
        'channel': np.random.choice(['online', 'branch', 'atm', 'mobile'], n_samples)
    }
    
    df = pd.DataFrame(data)
    
    # Inject some anomalous patterns (smurfing, structuring)
    anomalous_indices = np.random.choice(n_samples, size=int(n_samples * 0.05), replace=False)
    
    # Smurfing pattern: many small transactions
    df.loc[anomalous_indices[:len(anomalous_indices)//2], 'amount'] = np.random.uniform(9000, 9900, len(anomalous_indices)//2)
    
    # Structuring pattern: amounts just below reporting thresholds
    df.loc[anomalous_indices[len(anomalous_indices)//2:], 'amount'] = np.random.uniform(9500, 9999, len(anomalous_indices)//2)
    
    return df

if __name__ == "__main__":
    # Example usage
    config = {
        'contamination_rate': 0.05,
        'version': '1.0.0',
        'mlflow_uri': 'http://localhost:5000'
    }
    
    # Create and train model
    detector = AMLAnomalyDetector(config)
    training_data = create_sample_training_data()
    metrics = detector.train(training_data)
    
    print(f"Model trained successfully: {metrics.model_version}")
    print(f"Anomaly detection rate: {metrics.recall:.3f}")
    print(f"Top 5 important features: {dict(list(metrics.feature_importance.items())[:5])}")
    
    # Test prediction
    test_data = training_data.head(100)
    predictions = detector.predict(test_data)
    print(f"Predictions summary: {predictions['summary']}")