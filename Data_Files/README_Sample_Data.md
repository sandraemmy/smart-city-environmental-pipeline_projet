# Sample Data & Data Generators Guide

## Overview

This folder contains pre-generated sample data and production-ready data generator scripts for all 4 capstone projects. Students can start using data immediately without building generators from scratch.

---

## Sample Data Files

### 1. Sensor Data Project

**File**: `sample_data_sensor.csv`
- **Format**: CSV with headers
- **Records**: 30 sensor readings
- **Columns**: 
  - `sensor_id`: S001-S005
  - `temperature`: 20-40°C
  - `humidity`: 50-75%
  - `air_quality`: 35-82 ppm
  - `location`: Downtown, Airport, Suburb, Hospital, Mall
  - `timestamp`: ISO format with 5-minute intervals

**Usage**:
```bash
# View the data
head -20 sample_data_sensor.csv

# Load into Kafka via NiFi
# Use "List File" processor → "GetFile" → "ConvertRecord" → "PublishKafka"

# Or use the data generator script (see below)
```

### 2. Social Media Project

**File**: `sample_data_social_posts.jsonl`
- **Format**: JSON Lines (one JSON per line)
- **Records**: 20 posts
- **Fields**:
  - `post_id`: P001-P020
  - `user_id`: U001-U010
  - `username`: Unique usernames
  - `text`: Sample posts (positive, negative, neutral)
  - `timestamp`: ISO format
  - `likes`, `retweets`, `replies`: Engagement metrics
  - `hashtags`: Extracted from text (implied)

**Sentiment Distribution**:
- Positive (75% of posts)
- Negative (15% of posts)
- Neutral (10% of posts)

**Usage**:
```bash
# View a few records
head -3 sample_data_social_posts.jsonl

# Check sentiment distribution manually
grep -i "amazing\|love\|great\|best" sample_data_social_posts.jsonl | wc -l

# Process with Python:
# import json
# with open('sample_data_social_posts.jsonl') as f:
#   posts = [json.loads(line) for line in f]
```

### 3. E-Commerce Project

**File**: `sample_data_orders.jsonl`
- **Format**: JSON Lines
- **Records**: 20 orders
- **Fields**:
  - `order_id`: ORD00001-ORD00020
  - `customer_id`: C001-C012
  - `items`: Array of purchased items
  - `total`: Order total amount
  - `location`: 10 Indian cities
  - `payment_method`: credit_card, debit_card, upi, wallet
  - `timestamp`: ISO format
  - `status`: "new" (initial status)

**Reference Data**:
- `reference_products.csv`: 20 products with prices and warehouse IDs
- `reference_users.csv`: 20 customers with profiles

**Usage**:
```bash
# Load products to database first
# Then use orders.jsonl for order processing

# Check total revenue
python3 -c "
import json
total = 0
with open('sample_data_orders.jsonl') as f:
    for line in f:
        total += json.loads(line)['total']
print(f'Total Revenue: ${total:.2f}')
"
```

### 4. Fraud Detection Project

**File**: `sample_data_transactions.jsonl`
- **Format**: JSON Lines
- **Records**: 25 transactions (5% fraud)
- **Fields**:
  - `transaction_id`: TXN000001-TXN000025
  - `user_id`: U001-U012
  - `amount`: Transaction amount in INR
  - `merchant_id`: M101-M125
  - `merchant_category`: Electronics, Food, Luxury, etc.
  - `location`: Various cities and some foreign locations
  - `timestamp`: ISO format
  - `device`: mobile, card, online

**Fraud Cases** (look for these in sample data):
- Line 22: U003 spending 78,000 INR (unusual high amount)
- Line 24: U006 spending 42,000 INR at different merchant

**Reference Data**:
- `reference_merchants.csv`: 25 merchants with risk scores
- `reference_users.csv`: User profiles with fraud flags

---

## Data Generator Scripts

### Common Features

All generators support:
- **Kafka output**: Send data directly to Kafka topics
- **File output**: Export to CSV or JSONL
- **Batch mode**: Generate fixed number of records
- **Streaming mode**: Continuous generation with intervals
- **Realistic data**: Follows actual patterns and constraints

### 1. Sensor Data Generator

**Script**: `generate_sensor_data.py`

**Installation**:
```bash
chmod +x generate_sensor_data.py
pip install kafka-python  # Optional, for Kafka output
```

**Usage Examples**:

```bash
# Generate batch to console
python3 generate_sensor_data.py --batch 50

# Generate and send to Kafka
python3 generate_sensor_data.py --batch 100 \
    --kafka-broker kafka:9092

# Continuous stream (good for testing Spark Streaming)
python3 generate_sensor_data.py --stream \
    --interval 5 \
    --count 1000 \
    --kafka-broker kafka:9092

# Export to CSV for NiFi
python3 generate_sensor_data.py --batch 500 \
    --csv sensor_data_large.csv

# Without Kafka (fallback)
python3 generate_sensor_data.py --batch 100 --no-kafka
```

**Data Characteristics**:
- 5 sensors with location-specific temperature ranges
- Humidity variations per location
- Air quality anomalies in Hospital sensor (15% of readings)
- 5-second intervals between readings

### 2. Order Data Generator

**Script**: `generate_orders.py`

**Usage Examples**:

```bash
# Generate batch of orders
python3 generate_orders.py --batch 500

# Send continuous orders to Kafka
python3 generate_orders.py --stream \
    --interval 3 \
    --count 10000 \
    --kafka-broker kafka:9092

# Export to JSONL
python3 generate_orders.py --batch 1000 \
    --jsonl orders_large.jsonl

# Export to CSV (flattened)
python3 generate_orders.py --batch 1000 \
    --csv orders_large.csv
```

**Data Characteristics**:
- Random 1-3 items per order
- Prices from product catalog
- 10 cities with equal distribution
- Multiple payment methods
- Order IDs auto-increment from 1

**Generate High-Volume Test Data**:
```bash
# 10,000 orders for load testing
python3 generate_orders.py --batch 10000 --no-kafka --jsonl test_orders_10k.jsonl
```

### 3. Transaction Data Generator

**Script**: `generate_transactions.py`

**Usage Examples**:

```bash
# Generate batch with 5% fraud rate
python3 generate_transactions.py --batch 1000 --fraud-rate 0.05

# Continuous stream with higher fraud for testing
python3 generate_transactions.py --stream \
    --interval 2 \
    --count 5000 \
    --fraud-rate 0.15 \
    --kafka-broker kafka:9092

# Export for analysis
python3 generate_transactions.py --batch 5000 \
    --fraud-rate 0.10 \
    --jsonl transactions_labeled.jsonl
```

**Data Characteristics**:
- 50 user profiles with normal transaction patterns
- 120 merchants with risk scores
- Fraud types:
  - High amount (>3x average)
  - Unusual merchant
  - Unusual location (foreign countries)
  - High-risk merchant
- Realistic fraud rate (5-15%)

**Fraud Detection Testing**:
```bash
# Generate 100 transactions with 30% fraud for testing
python3 generate_transactions.py --batch 100 \
    --fraud-rate 0.30 \
    --no-kafka \
    --jsonl test_fraud_heavy.jsonl
```

---

## Loading Sample Data into Kafka

### Option 1: Using Python Script

```bash
# Terminal 1: Start Kafka and create topics
docker-compose up -d kafka
sleep 5
docker exec kafka kafka-topics --create --topic sensors_raw \
    --bootstrap-server localhost:9092 --partitions 3

# Terminal 2: Run generator
python3 generate_sensor_data.py --stream --interval 2
```

### Option 2: Using NiFi

1. Download sample data file (CSV)
2. Create NiFi flow:
   - ListFile processor (points to sample data folder)
   - GetFile processor
   - ConvertRecord processor (CSV to JSON)
   - PublishKafka processor

3. Configure PublishKafka:
   - Bootstrap Servers: kafka:9092
   - Topic: sensors_raw

### Option 3: Manual Kafka Producer

```bash
# Produce sample data to Kafka
cat sample_data_sensor.csv | kafka-console-producer \
    --topic sensors_raw \
    --bootstrap-server kafka:9092
```

---

## Data Loading Checklist

Before starting each project:

- [ ] **Sensor Project**
  - [ ] Download sample_data_sensor.csv
  - [ ] Run: `python3 generate_sensor_data.py --batch 100 --no-kafka`
  - [ ] Verify data format matches schema

- [ ] **Social Media Project**
  - [ ] Check sample_data_social_posts.jsonl exists
  - [ ] Run: `python3 generate_orders.py --batch 50 --no-kafka`
  - [ ] Verify JSON structure

- [ ] **E-Commerce Project**
  - [ ] Load reference_products.csv
  - [ ] Load reference_users.csv
  - [ ] Generate orders: `python3 generate_orders.py --batch 500 --jsonl`
  - [ ] Verify customer-product relationships

- [ ] **Fraud Detection Project**
  - [ ] Load reference_merchants.csv
  - [ ] Load reference_users.csv
  - [ ] Generate transactions: `python3 generate_transactions.py --batch 1000 --fraud-rate 0.05`
  - [ ] Identify fraud cases in sample data

---

## Troubleshooting Data Generation

**Issue**: "ModuleNotFoundError: No module named 'kafka'"
```bash
Solution: pip install kafka-python
```

**Issue**: "Connection refused" when sending to Kafka
```bash
Solution: Verify Kafka is running:
docker-compose ps | grep kafka
# Or use --no-kafka flag for file-only mode
```

**Issue**: Generated CSV has wrong format
```bash
Solution: Check with head command:
head -3 output.csv
# If headers missing, regenerate with --csv flag
```

**Issue**: Too much data for testing
```bash
Solution: Use smaller batch:
python3 generate_sensor_data.py --batch 10 --no-kafka
```

---

## Performance Guidelines

**For Local Development**:
- Sensor: 100-500 readings
- Orders: 100-1000 orders
- Transactions: 500-2000 transactions

**For Streaming Tests**:
- Interval: 2-5 seconds
- Duration: 5-10 minutes
- Rate: 1-10 messages/second

**For Load Testing**:
- Interval: 0.1-0.5 seconds (100-1000 msgs/sec)
- Duration: 10-30 minutes
- Count: 10,000-100,000 messages

**Memory Requirements**:
- Batch 10,000 records: ~50MB
- 1-hour streaming: ~100-200MB
- Full load test: 1GB+

---

## Extending Sample Data

To create your own custom data:

```python
# Example: Custom sensor data
from generate_sensor_data import SensorDataGenerator

gen = SensorDataGenerator(use_kafka=False)

# Add new sensor
gen.sensors["S006"] = {
    "location": "NewLocation",
    "temp_range": (15, 25),
    "humidity_range": (40, 60)
}

# Generate batch
readings = gen.generate_batch(count=100)
```

---

## Sample Data Statistics

### Sensor Data
- **Volume**: 30 rows (5 sensors × 6 readings each)
- **Time range**: 25 minutes
- **Missing values**: None
- **Anomalies**: Hospital sensor shows 1 high reading

### Social Posts
- **Volume**: 20 posts
- **Users**: 10 unique
- **Engagement range**: 5-567 likes
- **Sentiment**: Mixed (positive/negative/neutral)

### Orders
- **Volume**: 20 orders
- **Total revenue**: ~$7,000
- **Items per order**: 1-3
- **Customers**: 12 unique
- **Locations**: 8 cities

### Transactions
- **Volume**: 25 transactions
- **Total amount**: ~$800,000
- **Users**: 12
- **Merchants**: 25
- **Fraud cases**: 2 identifiable
- **Average amount**: ~$32,000 (high due to fraud)

---

**Ready to start? Pick a project and run the appropriate generator! 🚀**
