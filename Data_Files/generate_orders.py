#!/usr/bin/env python3
"""
E-Commerce Order Generator
Generates realistic orders and publishes to Kafka
"""

import json
import random
import time
import csv
from datetime import datetime, timedelta
from pathlib import Path

try:
    from kafka import KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False


class OrderDataGenerator:
    def __init__(self, use_kafka=True, kafka_broker="localhost:9092"):
        self.use_kafka = use_kafka and KAFKA_AVAILABLE
        self.kafka_broker = kafka_broker
        self.producer = None
        self.order_counter = 1
        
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
        
        # Product catalog
        self.products = {
            "P101": {"name": "Laptop", "price": 999.99, "category": "Electronics"},
            "P102": {"name": "Phone", "price": 599.99, "category": "Electronics"},
            "P103": {"name": "Tablet", "price": 399.99, "category": "Electronics"},
            "P104": {"name": "Headphones", "price": 99.99, "category": "Electronics"},
            "P105": {"name": "Monitor", "price": 249.99, "category": "Electronics"},
            "P106": {"name": "Keyboard", "price": 49.99, "category": "Accessories"},
            "P107": {"name": "Mouse", "price": 29.99, "category": "Accessories"},
            "P108": {"name": "USB Cable", "price": 9.99, "category": "Accessories"},
        }
        
        self.cities = ["Mumbai", "Delhi", "Bangalore", "Hyderabad", "Pune", 
                       "Chennai", "Kolkata", "Jaipur", "Ahmedabad", "Surat"]
        
        self.payment_methods = ["credit_card", "debit_card", "upi", "wallet", "net_banking"]
    
    def generate_order(self, base_time):
        """Generate a single order"""
        num_items = random.randint(1, 3)
        items = []
        total = 0
        
        for _ in range(num_items):
            product_id = random.choice(list(self.products.keys()))
            product = self.products[product_id]
            qty = random.randint(1, 3)
            
            item = {
                "product_id": product_id,
                "product_name": product["name"],
                "qty": qty,
                "price": product["price"]
            }
            items.append(item)
            total += product["price"] * qty
        
        order = {
            "order_id": f"ORD{self.order_counter:05d}",
            "customer_id": f"C{random.randint(1, 100):03d}",
            "items": items,
            "total": round(total, 2),
            "location": random.choice(self.cities),
            "payment_method": random.choice(self.payment_methods),
            "timestamp": base_time.isoformat() + "Z",
            "status": "new"
        }
        
        self.order_counter += 1
        return order
    
    def generate_batch(self, count=20):
        """Generate a batch of orders"""
        orders = []
        base_time = datetime.utcnow()
        
        for i in range(count):
            current_time = base_time + timedelta(seconds=i * 10)
            order = self.generate_order(current_time)
            orders.append(order)
            
            if self.use_kafka and self.producer:
                try:
                    self.producer.send("orders", value=order)
                except Exception as e:
                    print(f"✗ Error sending to Kafka: {e}")
        
        if self.use_kafka and self.producer:
            self.producer.flush()
        
        return orders
    
    def continuous_stream(self, interval=3, count=None):
        """Generate continuous order stream"""
        generated = 0
        
        print(f"Starting continuous order stream (interval={interval}s)")
        print("Press Ctrl+C to stop")
        
        try:
            while count is None or generated < count:
                order = self.generate_order(datetime.utcnow())
                
                if self.use_kafka and self.producer:
                    self.producer.send("orders", value=order)
                    print(f"[{generated}] Order {order['order_id']}: "
                          f"${order['total']:.2f} from {order['location']}")
                else:
                    print(f"[{generated}] {json.dumps(order)}")
                
                generated += 1
                time.sleep(interval)
        
        except KeyboardInterrupt:
            print(f"\n✓ Generated {generated} orders")
            if self.use_kafka and self.producer:
                self.producer.flush()
                self.producer.close()
    
    def export_to_jsonl(self, filename, count=100):
        """Export orders to JSONL file"""
        orders = self.generate_batch(count)
        
        with open(filename, 'w') as f:
            for order in orders:
                f.write(json.dumps(order) + '\n')
        
        print(f"✓ Exported {count} orders to {filename}")
    
    def export_to_csv(self, filename, count=100):
        """Export orders to CSV file (flattened)"""
        orders = self.generate_batch(count)
        
        with open(filename, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=[
                "order_id", "customer_id", "total", "location", 
                "payment_method", "timestamp", "status"
            ])
            writer.writeheader()
            for order in orders:
                flat_order = {k: v for k, v in order.items() if k != "items"}
                flat_order["items_count"] = len(order["items"])
                writer.writerow(flat_order)
        
        print(f"✓ Exported {count} orders to {filename}")


def main():
    import argparse
    
    parser = argparse.ArgumentParser(description="Order Data Generator")
    parser.add_argument("--kafka-broker", default="localhost:9092",
                       help="Kafka broker address")
    parser.add_argument("--no-kafka", action="store_true",
                       help="Skip Kafka and use file output only")
    parser.add_argument("--batch", type=int, default=20,
                       help="Generate batch of N orders")
    parser.add_argument("--stream", action="store_true",
                       help="Generate continuous stream")
    parser.add_argument("--interval", type=int, default=3,
                       help="Interval between orders (seconds)")
    parser.add_argument("--count", type=int, default=None,
                       help="Total orders to generate")
    parser.add_argument("--jsonl", type=str,
                       help="Export to JSONL file")
    parser.add_argument("--csv", type=str,
                       help="Export to CSV file")
    
    args = parser.parse_args()
    
    generator = OrderDataGenerator(
        use_kafka=not args.no_kafka,
        kafka_broker=args.kafka_broker
    )
    
    if args.jsonl:
        generator.export_to_jsonl(args.jsonl, count=args.batch)
    elif args.csv:
        generator.export_to_csv(args.csv, count=args.batch)
    elif args.stream:
        generator.continuous_stream(interval=args.interval, count=args.count)
    else:
        orders = generator.generate_batch(count=args.batch)
        print(f"\n✓ Generated {len(orders)} orders:\n")
        for order in orders[:3]:  # Show first 3
            print(json.dumps(order, indent=2))
        if len(orders) > 3:
            print(f"... and {len(orders) - 3} more orders")


if __name__ == "__main__":
    main()
