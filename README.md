# FinStreamX — Real-Time Fintech Data Platform for Transaction Intelligence

<div align="center">

![Python](https://img.shields.io/badge/Python-3.11+-blue.svg)
![Kafka](https://img.shields.io/badge/Kafka-Redpanda-red.svg)
![DuckDB](https://img.shields.io/badge/DuckDB-Analytics-yellow.svg)
![Airflow](https://img.shields.io/badge/Airflow-2.8-green.svg)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg)
![License](https://img.shields.io/badge/License-MIT-purple.svg)

**A production-grade data engineering platform for fintech transaction analytics, fraud detection, and business intelligence.**

[Architecture](#-architecture) •
[Quick Start](#-quick-start) •
[Features](#-features) •
[Business Metrics](#-business-metrics) •
[Project Structure](#-project-structure)

</div>

---

## 📋 Problem Statement

Modern fintech companies process **millions of transactions daily**, requiring:

- **Real-time fraud detection** and anomaly monitoring
- **Historical analytics** for business intelligence
- **Data quality assurance** across the entire pipeline
- **Scalable architecture** that handles exponential growth
- **Regulatory compliance** with data lineage and audit trails

### The Challenge

Traditional batch-only systems cannot detect fraud in real-time. Pure streaming systems lack historical context for ML models. FinStreamX solves this with a **Lambda Architecture** combining both paradigms.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           FinStreamX Architecture                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                              │
│  ┌──────────────┐    ┌───────────────┐    ┌────────────────────────────┐   │
│  │   Sources    │    │   Streaming   │    │     Lakehouse (Parquet)    │   │
│  ├──────────────┤    ├───────────────┤    ├────────────────────────────┤   │
│  │ Transaction  │───▶│    Kafka      │───▶│  Bronze   │ Raw events     │   │
│  │   Events     │    │   Producer    │    │  (Raw)    │ as-is          │   │
│  │              │    │               │    ├───────────┼────────────────┤   │
│  │ Merchant     │    │   Redpanda    │    │  Silver   │ Deduped,       │   │
│  │   Data       │    │   Cluster     │    │  (Clean)  │ validated      │   │
│  │              │    │               │    ├───────────┼────────────────┤   │
│  │ User         │    │    Kafka      │    │  Gold     │ Aggregated     │   │
│  │   Profiles   │    │   Consumer    │───▶│  (Agg)    │ analytics      │   │
│  └──────────────┘    └───────────────┘    └────────────────────────────┘   │
│                                                           │                 │
│                                                           ▼                 │
│  ┌──────────────────────────────────────┐    ┌────────────────────────┐   │
│  │          Orchestration               │    │    Data Warehouse      │   │
│  ├──────────────────────────────────────┤    ├────────────────────────┤   │
│  │                                      │    │                        │   │
│  │   ┌────────┐  ┌────────┐  ┌──────┐  │    │   fact_transactions    │   │
│  │   │Bronze  │─▶│Silver  │─▶│ Gold │  │───▶│   dim_users            │   │
│  │   │to      │  │to      │  │ Load │  │    │   dim_merchants        │   │
│  │   │Silver  │  │Gold    │  │      │  │    │   dim_time             │   │
│  │   └────────┘  └────────┘  └──────┘  │    │                        │   │
│  │                                      │    │   📊 Star Schema       │   │
│  │   Apache Airflow DAGs               │    │   DuckDB / PostgreSQL  │   │
│  └──────────────────────────────────────┘    └────────────────────────┘   │
│                                                           │                 │
│                                                           ▼                 │
│                            ┌─────────────────────────────────────────┐     │
│                            │         Business Intelligence           │     │
│                            ├─────────────────────────────────────────┤     │
│                            │  📈 Dashboards   📊 Reports   🚨 Alerts │     │
│                            └─────────────────────────────────────────┘     │
│                                                                              │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Key Design Decisions

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| **Streaming** | Redpanda (Kafka-compatible) | Low latency, simple ops, Kafka API compatible |
| **Storage** | Parquet on local/S3 | Columnar, compressed, great for analytics |
| **Warehouse** | DuckDB | Embedded, fast OLAP, no server needed |
| **Orchestration** | Apache Airflow | Industry standard, rich ecosystem |
| **Validation** | Pydantic | Type-safe, fast, great error messages |

---

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.11+
- 8GB RAM recommended

### Option 1: Docker Compose (Recommended)

```bash
# Clone and navigate to project
cd FinStreamX

# Start all services
docker-compose up -d

# View logs
docker-compose logs -f

# Access UIs:
# - Redpanda Console: http://localhost:8080
# - Airflow: http://localhost:8081 (admin/admin)
```

### Option 2: Local Development

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # or `venv\Scripts\activate` on Windows

# Install dependencies
pip install -r requirements.txt

# Copy environment config
cp .env.example .env

# Generate sample data
python -c "
from src.producers.transaction_producer import TransactionProducer
producer = TransactionProducer(num_users=100)
transactions = producer.generate_batch(size=1000)
print(f'Generated {len(transactions)} transactions')
"

# Run transformations
python -m src.transformers.bronze_to_silver
python -m src.transformers.silver_to_gold

# Initialize warehouse
python -m src.warehouse.warehouse_manager init
python -m src.warehouse.warehouse_manager kpis
```

### Running Tests

```bash
# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ -v --cov=src --cov-report=html
```

---

## ✨ Features

### 🔄 Real-Time Streaming
- **High-throughput producer** generating realistic fintech transactions
- **Configurable fraud injection** for testing detection systems
- **Geographic distribution** across 8 global regions
- **Multiple payment methods** (cards, wallets, crypto, transfers)

### ✅ Data Validation
- **Schema validation** with Pydantic models
- **Duplicate detection** with in-memory LRU cache
- **Amount bounds checking** (configurable min/max)
- **Late event detection** with configurable thresholds
- **Business rule validation** (refund limits, device requirements)

### 🏢 Lakehouse Architecture
- **Bronze (Raw)**: Immutable event log with full lineage
- **Silver (Clean)**: Deduplicated, validated, quality-scored
- **Gold (Analytics)**: Pre-aggregated business metrics

### 📊 Star Schema Warehouse
- **Fact table**: `fact_transactions` with 20+ measures
- **Dimensions**: Users, Merchants, Time, Location, Payment Methods
- **Pre-built views**: Transaction details, merchant performance, user behavior

### 🔧 Orchestration
- **Daily pipeline DAG**: Bronze → Silver → Gold → Warehouse
- **Sample data generator DAG**: For testing and demos
- **Streaming monitor DAG**: Health checks every 15 minutes

---

## 📈 Business Metrics

### Transaction Intelligence

| Metric | Description | Use Case |
|--------|-------------|----------|
| **TPV** (Total Payment Volume) | Sum of all transaction amounts | Revenue tracking |
| **ATM** (Average Transaction Value) | Mean transaction amount | Pricing strategy |
| **Fraud Rate** | % of flagged transactions | Risk management |
| **Approval Rate** | % of successful transactions | Payment optimization |

### Customer Analytics

| Metric | Description | Use Case |
|--------|-------------|----------|
| **CAC** (Customer Acquisition Cost) | Cost per new customer | Marketing ROI |
| **LTV** (Lifetime Value) | Total revenue per customer | Segmentation |
| **RFM Score** | Recency, Frequency, Monetary | Retention campaigns |
| **Churn Risk** | Probability of customer leaving | Proactive engagement |

### Operational Metrics

| Metric | Description | Use Case |
|--------|-------------|----------|
| **Pipeline Latency** | Time from event to analytics | SLA monitoring |
| **Data Quality Score** | Completeness, accuracy, timeliness | Data governance |
| **DLQ Size** | Failed message count | Error monitoring |
| **Processing Throughput** | Events per second | Capacity planning |

### Sample Analytics Queries

```sql
-- Daily revenue by merchant category
SELECT 
    merchant_category,
    SUM(amount_usd) as revenue,
    COUNT(*) as transactions
FROM v_transaction_details
WHERE transaction_date >= CURRENT_DATE - INTERVAL '7 days'
GROUP BY merchant_category
ORDER BY revenue DESC;

-- Fraud rate by payment method
SELECT 
    payment_method_name,
    COUNT(*) as total,
    SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END) as flagged,
    ROUND(SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as fraud_rate
FROM v_transaction_details
GROUP BY payment_method_name
ORDER BY fraud_rate DESC;
```

---

## 📁 Project Structure

```
FinStreamX/
├── docker-compose.yml          # Multi-service orchestration
├── Dockerfile                  # Application container
├── requirements.txt            # Python dependencies
├── .env.example               # Environment template
│
├── src/
│   ├── __init__.py
│   ├── config.py              # Centralized configuration
│   │
│   ├── schemas/
│   │   └── transaction.py     # Pydantic models
│   │
│   ├── producers/
│   │   └── transaction_producer.py  # Kafka producer
│   │
│   ├── consumers/
│   │   └── transaction_consumer.py  # Kafka consumer
│   │
│   ├── validators/
│   │   └── transaction_validator.py # Validation logic
│   │
│   ├── transformers/
│   │   ├── bronze_to_silver.py      # Raw → Clean
│   │   └── silver_to_gold.py        # Clean → Analytics
│   │
│   └── warehouse/
│       ├── ddl.sql                  # Star schema DDL
│       ├── analytics_queries.sql    # BI queries
│       └── warehouse_manager.py     # DuckDB operations
│
├── dags/
│   └── finstreamx_pipeline.py       # Airflow DAGs
│
├── data/
│   ├── raw/                   # Bronze layer
│   ├── clean/                 # Silver layer
│   ├── analytics/             # Gold layer
│   └── reference/
│       ├── users.json
│       └── merchants.json
│
├── tests/
│   ├── test_validators.py
│   └── test_transformers.py
│
└── docs/
    ├── architecture.md
    └── business_metrics.md
```

---

## 🔧 Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker addresses |
| `KAFKA_TOPIC_TRANSACTIONS` | `transactions` | Main topic name |
| `DATA_RAW_PATH` | `./data/raw` | Bronze layer path |
| `DATA_CLEAN_PATH` | `./data/clean` | Silver layer path |
| `DATA_ANALYTICS_PATH` | `./data/analytics` | Gold layer path |
| `DUCKDB_PATH` | `./data/finstreamx.duckdb` | Warehouse file |
| `MAX_TRANSACTION_AMOUNT` | `1000000` | Validation threshold |
| `LATE_EVENT_THRESHOLD_SECONDS` | `3600` | Late event detection |

---

## 📸 Screenshots

> *Add screenshots here after running the system*

### Redpanda Console
![Redpanda Console](docs/screenshots/redpanda-console.png)
*Real-time view of transaction events flowing through Kafka*

### Airflow DAGs
![Airflow DAGs](docs/screenshots/airflow-dags.png)
*Daily transformation pipeline with task dependencies*

### Analytics Dashboard
![Analytics](docs/screenshots/analytics-dashboard.png)
*Business metrics and KPI visualization*

---

## 🛠️ Development

### Adding a New Validation Rule

```python
# In src/validators/transaction_validator.py

def _check_custom_rule(self, transaction: TransactionEvent) -> Optional[str]:
    """Custom business rule validation."""
    if some_condition:
        return "Error message"
    return None

# Add to validate() method:
custom_error = self._check_custom_rule(transaction)
if custom_error:
    errors.append(custom_error)
```

### Adding a New Gold Aggregation

```python
# In src/transformers/silver_to_gold.py

def _create_custom_metric(self, df) -> pa.Table:
    """Create custom aggregation."""
    result = df.groupby(['dimension']).agg({
        'amount_usd': 'sum',
        'transaction_id': 'count',
    }).reset_index()
    return pa.Table.from_pandas(result)

# Add to transform() method:
custom_metrics = self._create_custom_metric(df)
outputs["custom_metrics"] = self._write_gold_table(
    custom_metrics, "custom_metrics", output_date
)
```

---

## 📚 Technical Deep Dives

### Why Redpanda over Kafka?

- **Simpler Operations**: No ZooKeeper, single binary
- **Lower Latency**: C++ implementation, < 10ms p99
- **100% Kafka API Compatible**: Drop-in replacement
- **Lower Resource Usage**: Great for local development

### Why DuckDB for the Warehouse?

- **Embedded**: No server to manage
- **Blazing Fast Analytics**: Vectorized execution
- **Parquet Native**: Reads directly from lake
- **Portable**: Single file database

### Data Quality Strategy

1. **Schema Validation**: Pydantic catches type errors at ingestion
2. **Deduplication**: In-memory LRU with configurable TTL
3. **Quality Scoring**: Each record gets 0-100 completeness score
4. **DLQ**: Failed records preserved for analysis
5. **Lineage**: Source file tracked through all transformations

---

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

---

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 👤 Author

Built as a portfolio project demonstrating production-grade data engineering practices for fintech applications.

---

<div align="center">

**[⬆ Back to Top](#finstreamx--real-time-fintech-data-platform-for-transaction-intelligence)**

</div>
