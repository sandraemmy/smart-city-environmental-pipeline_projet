#!/usr/bin/env python3
"""
Banking Transaction Generator with Fraud Scenarios
Generates realistic transactions with some fraud cases
"""

import json
import random
import time
from datetime import datetime, timedelta

try:
    from kafka import KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False


class TransactionDataGenerator:
    def __init__(self, use_kafka=True, kafka_broker="localhost:9092"):
        self.use_kafka = use_kafka and KAFKA_AVAILABLE
        self.kafka_broker = kafka_broker
        self.producer = None
        self.txn_counter = 1
        
        if self.use_kafka:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=[kafka_broker],
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    request_timeout_ms=10000
                )
                print(f"✓ Connected to Kafka: {kafka_broker}")
            except Exception as e:
                print(f"✗ Kafka connection failed: {e}")
                self.use_kafka = False
        
        # User transaction profiles (normal behavior)
        self.user_profiles = {
            f"U{i:03d}": {
                "avg_amount": random.uniform(500, 5000),
                "max_daily": random.uniform(2000, 15000),
                "preferred_merchants": random.sample(
                    [f"M{j:03d}" for j in range(1, 30)], k=5
                ),
                "preferred_city": random.choice([
                    "Mumbai", "Delhi", "Bangalore", "Hyderabad", "Pune"
                ])
            }
            for i in range(1, 51)
        }
        
        self.merchants = {
            f"M{i:03d}": {
                "name": f"Merchant_{i}",
                "category": random.choice([
                    "Electronics", "Food", "Luxury", "Travel", "Retail"
                ]),
                "city": random.choice([
                    "Mumbai", "Delhi", "Bangalore", "Hyderabad", "Pune",
                    "Chennai", "Kolkata", "Jaipur"
                ]),
                "risk_score": random.randint(1, 10)
            }
            for i in range(1, 121)
        }
        
        self.devices = ["mobile", "card", "online"]
    
    def generate_normal_transaction(self, user_id, base_time):
        """Generate normal transaction based on user profile"""
        profile = self.user_profiles[user_id]
        
        # Amount close to user's average
        amount = profile["avg_amount"] + random.gauss(0, profile["avg_amount"] * 0.3)
        amount = max(10, min(amount, profile["max_daily"]))
        
        merchant_id = random.choice(profile["preferred_merchants"])
        merchant = self.merchants[merchant_id]
        
        transaction = {
            "transaction_id": f"TXN{self.txn_counter:06d}",
            "user_id": user_id,
            "amount": round(amount, 2),
            "merchant_id": merchant_id,
            "merchant_name": merchant["name"],
            "merchant_category": merchant["category"],
            "location": merchant["city"],
            "timestamp": base_time.isoformat() + "Z",
            "device": random.choice(self.devices),
            "fraud_label": "normal"
        }
        
        self.txn_counter += 1
        return transaction
    
    def generate_fraud_transaction(self, user_id, fraud_type, base_time):
        """Generate fraudulent transaction"""
        profile = self.user_profiles[user_id]
        merchant = random.choice(list(self.merchants.values()))
        
        if fraud_type == "high_amount":
            # Unusually high amount
            amount = profile["max_daily"] * random.uniform(1.5, 3.0)
        elif fraud_type == "unusual_merchant":
            # Merchant not in user's preferred list
            amount = profile["avg_amount"] * random.uniform(0.8, 1.2)
        elif fraud_type == "rapid_transactions":
            # High-frequency transactions
            amount = random.uniform(100, 1000)
        elif fraud_type == "unusual_location":
            # Transaction from different city
            amount = profile["avg_amount"]
            merchant["city"] = random.choice([
                "Singapore", "Dubai", "Bangkok", "London", "New York"
            ])
        elif fraud_type == "high_risk_merchant":
            # High risk merchant
            amount = profile["avg_amount"] * random.uniform(1.5, 2.0)
            # Select high-risk merchant
            high_risk = [m for m in self.merchants.values() if m["risk_score"] >= 8]
            if high_risk:
                merchant = random.choice(high_risk)
        else:
            amount = profile["avg_amount"]
        
        transaction = {
            "transaction_id": f"TXN{self.txn_counter:06d}",
            "user_id": user_id,
            "amount": round(amount, 2),
            "merchant_id": random.choice(list(self.merchants.keys())),
            "merchant_name": merchant["name"],
            "merchant_category": merchant["category"],
            "location": merchant["city"],
            "timestamp": base_time.isoformat() + "Z",
            "device": random.choice(self.devices),
            "fraud_label": "fraud"
        }
        
        self.txn_counter += 1
        return transaction
    
    def generate_transaction(self, user_id, base_time, fraud_probability=0.05):
        """Generate transaction (normal or fraudulent based on probability)"""
        if random.random() < fraud_probability:
            fraud_type = random.choice([
                "high_amount", "unusual_merchant", "unusual_location",
                "high_risk_merchant"
            ])
            return self.generate_fraud_transaction(user_id, fraud_type, base_time)
        else:
            return self.generate_normal_transaction(user_id, base_time)
    
    def generate_batch(self, count=100, fraud_probability=0.05):
        """Generate a batch of transactions"""
        transactions = []
        base_time = datetime.utcnow()
        
        for i in range(count):
            user_id = random.choice(list(self.user_profiles.keys()))
            current_time = base_time + timedelta(seconds=i * 2)
            txn = self.generate_transaction(user_id, current_time, fraud_probability)
            transactions.append(txn)
            
            if self.use_kafka and self.producer:
                try:
                    self.producer.send("transactions", value=txn)
                except Exception as e:
                    print(f"✗ Error: {e}")
        
        if self.use_kafka and self.producer:
            self.producer.flush()
        
        return transactions
    
    def continuous_stream(self, interval=2, count=None, fraud_probability=0.05):
        """Generate continuous transaction stream"""
        generated = 0
        fraud_count = 0
        
        print(f"Starting continuous transaction stream (fraud_rate={fraud_probability*100}%)")
        print("Press Ctrl+C to stop\n")
        
        try:
            while count is None or generated < count:
                user_id = random.choice(list(self.user_profiles.keys()))
                txn = self.generate_transaction(user_id, datetime.utcnow(), fraud_probability)
                
                if txn["fraud_label"] == "fraud":
                    fraud_count += 1
                    marker = "⚠️ FRAUD"
                else:
                    marker = "✓"
                
                if self.use_kafka and self.producer:
                    self.producer.send("transactions", value=txn)
                    print(f"[{generated}] {marker} {txn['transaction_id']}: "
                          f"${txn['amount']:.2f} @ {txn['merchant_name']}")
                else:
                    print(f"[{generated}] {marker} {json.dumps(txn)}")
                
                generated += 1
                time.sleep(interval)
        
        except KeyboardInterrupt:
            fraud_rate = (fraud_count / generated * 100) if generated > 0 else 0
            print(f"\n✓ Generated {generated} transactions ({fraud_rate:.1f}% fraud)")
            if self.use_kafka and self.producer:
                self.producer.flush()
                self.producer.close()
    
    def export_to_jsonl(self, filename, count=100, fraud_probability=0.05):
        """Export transactions to JSONL file"""
        transactions = self.generate_batch(count, fraud_probability)
        
        fraud_count = sum(1 for t in transactions if t["fraud_label"] == "fraud")
        
        with open(filename, 'w') as f:
            for txn in transactions:
                f.write(json.dumps(txn) + '\n')
        
        fraud_rate = (fraud_count / len(transactions) * 100)
        print(f"✓ Exported {len(transactions)} transactions to {filename}")
        print(f"  Fraud cases: {fraud_count} ({fraud_rate:.1f}%)")


def main():
    import argparse
    
    parser = argparse.ArgumentParser(description="Transaction Data Generator")
    parser.add_argument("--kafka-broker", default="localhost:9092",
                       help="Kafka broker address")
    parser.add_argument("--no-kafka", action="store_true",
                       help="Skip Kafka and use file output only")
    parser.add_argument("--batch", type=int, default=100,
                       help="Generate batch of N transactions")
    parser.add_argument("--stream", action="store_true",
                       help="Generate continuous stream")
    parser.add_argument("--interval", type=int, default=2,
                       help="Interval between transactions (seconds)")
    parser.add_argument("--count", type=int, default=None,
                       help="Total transactions to generate")
    parser.add_argument("--fraud-rate", type=float, default=0.05,
                       help="Fraud probability (0-1)")
    parser.add_argument("--jsonl", type=str,
                       help="Export to JSONL file")
    
    args = parser.parse_args()
    
    generator = TransactionDataGenerator(
        use_kafka=not args.no_kafka,
        kafka_broker=args.kafka_broker
    )
    
    if args.jsonl:
        generator.export_to_jsonl(args.jsonl, count=args.batch, 
                                 fraud_probability=args.fraud_rate)
    elif args.stream:
        generator.continuous_stream(interval=args.interval, count=args.count,
                                   fraud_probability=args.fraud_rate)
    else:
        transactions = generator.generate_batch(count=args.batch,
                                              fraud_probability=args.fraud_rate)
        print(f"\n✓ Generated {len(transactions)} transactions:\n")
        for txn in transactions[:3]:
            print(json.dumps(txn, indent=2))
        if len(transactions) > 3:
            print(f"... and {len(transactions) - 3} more transactions")


if __name__ == "__main__":
    main()
