"""
AML Transaction Data Simulator
Simulates realistic transaction data for testing the AML platform
"""

import json
import time
import random
import datetime
from typing import List, Dict, Any
from dataclasses import dataclass
from faker import Faker
import numpy as np
from kafka import KafkaProducer
import uuid

# Configure Faker
fake = Faker()
Faker.seed(42)  # For reproducible data

@dataclass
class TransactionGenerator:
    """Generates realistic transaction data"""
    
    # High-risk countries and jurisdictions
    HIGH_RISK_COUNTRIES = [
        'AF', 'IR', 'KP', 'SY', 'SD', 'CU', 'RU', 'BY', 'MM', 'IQ', 'LY', 'LB', 'YE', 'SS'
    ]
    
    # Medium-risk countries
    MEDIUM_RISK_COUNTRIES = [
        'CN', 'IN', 'PK', 'BD', 'VN', 'PH', 'TH', 'MY', 'ID', 'NG', 'EG', 'TR', 'AR', 'BR', 'MX'
    ]
    
    # Transaction types
    TRANSACTION_TYPES = [
        'wire_transfer', 'ach', 'card_payment', 'cash_deposit', 'check', 'crypto', 'forex'
    ]
    
    # Channel types
    CHANNELS = ['online', 'mobile', 'branch', 'atm', 'call_center', 'api']
    
    # Entity types
    ENTITY_TYPES = ['individual', 'business', 'trust', 'charity', 'shell_company']
    
    def __init__(self, kafka_brokers: str = 'localhost:9092'):
        self.kafka_producer = KafkaProducer(
            bootstrap_servers=kafka_brokers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        
        # Keep track of entities for realistic patterns
        self.entities = {}
        self.transaction_history = []
    
    def generate_entity(self, entity_type: str = None) -> Dict[str, Any]:
        """Generate a realistic entity"""
        
        entity_type = entity_type or random.choices(
            self.ENTITY_TYPES,
            weights=[70, 25, 3, 1.5, 0.5]  # Individual, Business, Trust, Charity, Shell
        )[0]
        
        entity_id = str(uuid.uuid4())[:16].upper()
        
        # Generate country based on entity type
        if entity_type == 'shell_company':
            country = random.choice(self.HIGH_RISK_COUNTRIES + ['US', 'UK', 'SG', 'HK'])
        elif entity_type in ['trust', 'charity']:
            country = random.choices(['US', 'UK', 'CH', 'SG'], weights=[40, 30, 20, 10])[0]
        else:
            country = random.choices(
                self.HIGH_RISK_COUNTRIES + self.MEDIUM_RISK_COUNTRIES + ['US', 'UK', 'SG', 'HK', 'CA', 'DE', 'FR'],
                weights=[2, 8, 40, 30, 5, 5, 5, 3, 2]  # Weighted by risk level
            )[0]
        
        # Generate name based on entity type
        if entity_type == 'individual':
            first_name = fake.first_name()
            last_name = fake.last_name()
            name = f"{first_name} {last_name}"
            tax_id = fake.ssn() if country == 'US' else fake.random_int(min=100000000, max=999999999)
        else:
            name = fake.company()
            tax_id = fake.random_int(min=10000000, max=99999999)
        
        # Risk scoring
        risk_factors = []
        risk_score = 0.0
        
        # Country-based risk
        if country in self.HIGH_RISK_COUNTRIES:
            risk_score += 0.6
            risk_factors.append('high_risk_jurisdiction')
        elif country in self.MEDIUM_RISK_COUNTRIES:
            risk_score += 0.3
            risk_factors.append('medium_risk_jurisdiction')
        
        # Entity type risk
        if entity_type == 'shell_company':
            risk_score += 0.8
            risk_factors.append('shell_company')
        elif entity_type == 'trust':
            risk_score += 0.4
            risk_factors.append('trust_structure')
        elif entity_type == 'charity':
            risk_score += 0.2
            risk_factors.append('non_profit')
        
        risk_score = min(risk_score, 1.0)
        
        entity = {
            'entity_id': entity_id,
            'entity_type': entity_type,
            'name': name,
            'tax_id': str(tax_id),
            'country_of_residence': country,
            'country_of_incorporation': country if entity_type != 'individual' else None,
            'risk_score': round(risk_score, 3),
            'kyc_status': random.choices(['verified', 'pending', 'failed'], weights=[80, 15, 5])[0],
            'sanctions_screened': random.choices([True, False], weights=[95, 5])[0],
            'pep_status': random.choices([True, False], weights=[3, 97])[0],  # 3% PEP rate
            'watchlist_hits': [],
            'created_date': fake.date_time_between(start_date='-2y', end_date='now').isoformat()
        }
        
        self.entities[entity_id] = entity
        return entity
    
    def generate_transaction(self, suspicious: bool = False) -> Dict[str, Any]:
        """Generate a single transaction"""
        
        transaction_id = f"TXN_{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}_{str(uuid.uuid4())[:8].upper()}"
        
        # Generate parties
        source_entity = self.generate_entity()
        dest_entity = self.generate_entity()
        
        # Generate transaction details
        timestamp = datetime.datetime.now() + datetime.timedelta(
            seconds=random.randint(-3600, 0)
        )
        
        transaction_type = random.choices(
            self.TRANSACTION_TYPES,
            weights=[35, 25, 20, 10, 5, 3, 2]  # Wire, ACH, Card, Cash, Check, Crypto, Forex
        )[0]
        
        channel = random.choices(
            self.CHANNELS,
            weights=[40, 30, 15, 8, 5, 2]  # Online, Mobile, Branch, ATM, Call, API
        )[0]
        
        # Amount generation with suspicious patterns
        if suspicious:
            # Suspicious patterns
            pattern = random.choices(
                ['structuring', 'smurfing', 'high_value', 'rapid_velocity'],
                weights=[40, 30, 20, 10]
            )[0]
            
            if pattern == 'structuring':
                # Amounts just under reporting thresholds
                base_amount = random.choices([9500, 9600, 9700, 9800, 9900])[0]
                amount = base_amount + random.uniform(-500, 500)
            elif pattern == 'smurfing':
                # Multiple small amounts
                amount = random.uniform(5000, 9000)
            elif pattern == 'high_value':
                # Large amounts
                amount = random.uniform(100000, 5000000)
            else:  # rapid_velocity
                amount = random.uniform(10000, 100000)
        else:
            # Normal amounts with realistic distribution
            # Log-normal distribution for realistic amount distribution
            amount = np.random.lognormal(7, 2)  # Mean around $1096, log-normal distribution
        
        amount = round(amount, 2)
        
        # Currency selection
        currency = 'USD'  # In production, would include multiple currencies
        
        # Cross-border detection
        source_country = source_entity['country_of_residence']
        dest_country = dest_entity['country_of_residence']
        cross_border = source_country != dest_country
        
        # Time-based features
        hour_of_day = timestamp.hour
        is_weekend = timestamp.weekday() >= 5
        is_business_hours = 9 <= hour_of_day <= 17
        
        # Generate transaction
        transaction = {
            'transaction_id': transaction_id,
            'transaction_type': transaction_type,
            'amount': amount,
            'currency': currency,
            'timestamp': timestamp.isoformat(),
            'source_account': f"ACC_{source_entity['entity_id'][:8]}_{fake.random_int(1000, 9999)}",
            'destination_account': f"ACC_{dest_entity['entity_id'][:8]}_{fake.random_int(1000, 9999)}",
            'source_party': source_entity,
            'destination_party': dest_entity,
            'reference_number': fake.bothify(text='REF-########'),
            'description': fake.sentence(nb_words=5),
            'channel': channel,
            'location': {
                'city': fake.city(),
                'country': random.choice([source_country, dest_country]),
                'ip_address': fake.ipv4() if channel in ['online', 'mobile'] else None,
                'coordinates': [round(random.uniform(-90, 90), 6), round(random.uniform(-180, 180), 6)]
            },
            'cross_border': cross_border,
            'jurisdictions': [source_country, dest_country] if cross_border else [source_country],
            'original_amount': amount,
            'original_currency': currency,
            'exchange_rate': 1.0 if currency == 'USD' else round(random.uniform(0.5, 2.0), 4),
            'fees': round(amount * random.uniform(0.001, 0.05), 2),
            'processing_time_ms': random.randint(50, 2000),
            'suspicious_pattern': suspicious,
            'metadata': {
                'source_system': random.choices(['core_banking', 'card_system', 'wire_system', 'crypto_exchange']),
                'batch_id': fake.bothify(text='BATCH-########'),
                'generated_at': datetime.datetime.now().isoformat()
            }
        }
        
        return transaction
    
    def generate_batch(self, count: int, suspicious_ratio: float = 0.05) -> List[Dict[str, Any]]:
        """Generate a batch of transactions"""
        
        transactions = []
        
        for _ in range(count):
            is_suspicious = random.random() < suspicious_ratio
            transaction = self.generate_transaction(suspicious=is_suspicious)
            transactions.append(transaction)
        
        return transactions
    
    def send_to_kafka(self, transactions: List[Dict[str, Any]], topic: str = 'aml_transactions'):
        """Send transactions to Kafka"""
        
        sent_count = 0
        for transaction in transactions:
            try:
                self.kafka_producer.send(topic, key=transaction['transaction_id'], value=transaction)
                sent_count += 1
            except Exception as e:
                print(f"Error sending transaction {transaction['transaction_id']}: {e}")
        
        self.kafka_producer.flush()
        print(f"Sent {sent_count} transactions to Kafka topic '{topic}'")
        
        return sent_count
    
    def simulate_stream(self, duration_seconds: int = 3600, transactions_per_second: int = 10):
        """Simulate continuous transaction stream"""
        
        print(f"Starting transaction simulation for {duration_seconds} seconds at {transactions_per_second} TPS")
        print(f"Expected total transactions: {duration_seconds * transactions_per_second}")
        
        start_time = time.time()
        transaction_count = 0
        
        while time.time() - start_time < duration_seconds:
            batch_start = time.time()
            
            # Generate batch for this second
            batch_size = max(1, transactions_per_second + random.randint(-5, 5))
            suspicious_ratio = 0.1  # 10% suspicious in simulation
            
            transactions = self.generate_batch(batch_size, suspicious_ratio)
            
            # Send to Kafka
            sent_count = self.send_to_kafka(transactions)
            transaction_count += sent_count
            
            # Calculate sleep time to maintain rate
            batch_duration = time.time() - batch_start
            sleep_time = max(0, 1.0 - batch_duration)
            time.sleep(sleep_time)
            
            # Progress reporting
            elapsed = time.time() - start_time
            if elapsed % 60 < 1:  # Every minute
                rate = transaction_count / elapsed if elapsed > 0 else 0
                print(f"Elapsed: {elapsed:.0f}s, Transactions: {transaction_count}, Rate: {rate:.1f} TPS")
        
        total_duration = time.time() - start_time
        avg_rate = transaction_count / total_duration if total_duration > 0 else 0
        
        print(f"\nSimulation completed:")
        print(f"Total duration: {total_duration:.1f} seconds")
        print(f"Total transactions: {transaction_count}")
        print(f"Average rate: {avg_rate:.1f} TPS")

def main():
    """Main simulation function"""
    
    import argparse
    
    parser = argparse.ArgumentParser(description='AML Transaction Data Simulator')
    parser.add_argument('--kafka-brokers', default='localhost:9092', help='Kafka broker addresses')
    parser.add_argument('--duration', type=int, default=3600, help='Simulation duration in seconds')
    parser.add_argument('--tps', type=int, default=10, help='Transactions per second')
    parser.add_argument('--batch-size', type=int, default=100, help='Batch size for一次性 generation')
    parser.add_argument('--suspicious-ratio', type=float, default=0.05, help='Ratio of suspicious transactions')
    parser.add_argument('--mode', choices=['stream', 'batch'], default='batch', help='Simulation mode')
    
    args = parser.parse_args()
    
    # Initialize generator
    generator = TransactionGenerator(args.kafka_brokers)
    
    try:
        if args.mode == 'stream':
            generator.simulate_stream(args.duration, args.tps)
        else:
            # Generate batch
            print(f"Generating {args.batch_size} transactions...")
            transactions = generator.generate_batch(args.batch_size, args.suspicious_ratio)
            
            # Save to file for inspection
            with open(f'sample_transactions_{datetime.datetime.now().strftime("%Y%m%d_%H%M%S")}.json', 'w') as f:
                json.dump(transactions, f, indent=2)
            
            print(f"Generated {len(transactions)} transactions")
            print(f"Suspicious transactions: {sum(1 for t in transactions if t['suspicious_pattern'])}")
            
            # Send to Kafka
            generator.send_to_kafka(transactions)
            
    except KeyboardInterrupt:
        print("\nSimulation interrupted by user")
    except Exception as e:
        print(f"Simulation error: {e}")
        raise
    finally:
        generator.kafka_producer.close()

if __name__ == "__main__":
    main()