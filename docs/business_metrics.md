# Business Metrics & Insights

## Overview

This document outlines the key business metrics, KPIs, and analytics insights that FinStreamX provides for fintech operations. These metrics are designed to drive actionable insights for product, finance, risk, and operations teams.

---

## 📊 Tier 1: Executive Metrics

### Revenue & Growth

| Metric | Definition | Target | Frequency |
|--------|-----------|--------|-----------|
| **TPV (Total Payment Volume)** | Sum of all transaction amounts | 15% MoM growth | Daily |
| **Net Revenue** | TPV × Take Rate - Processing Costs | 20% MoM growth | Daily |
| **Take Rate** | Revenue / TPV | 2.0-2.5% | Monthly |
| **Transaction Count** | Number of completed transactions | 10% MoM growth | Daily |

### Customer Health

| Metric | Definition | Target | Frequency |
|--------|-----------|--------|-----------|
| **Active Users** | Users with ≥1 transaction in period | 25% MoM growth | Weekly |
| **User Retention** | % of users transacting again in 30 days | > 60% | Monthly |
| **DAU/MAU Ratio** | Daily Active Users / Monthly Active Users | > 20% | Daily |

---

## 📈 Tier 2: Operational Metrics

### Transaction Performance

| Metric | Definition | Alert Threshold | Action |
|--------|-----------|-----------------|--------|
| **Approval Rate** | Successful / Total transactions | < 95% | Review gateway |
| **Average Transaction Value** | Mean transaction amount | ±20% from baseline | Investigate |
| **Peak TPS** | Max transactions per second | > 1000 TPS | Scale infrastructure |
| **Processing Latency** | Time from initiation to completion | > 3 seconds | Optimize pipeline |

### Payment Method Distribution

Track the mix of payment methods to inform partnership and product decisions:

```
Credit Card:     45% ████████████████████████
Debit Card:      25% █████████████
Digital Wallet:  15% ████████
Bank Transfer:   10% █████
Crypto:           5% ███
```

---

## 🚨 Tier 3: Risk & Fraud Metrics

### Fraud Detection

| Metric | Definition | Target | Alert |
|--------|-----------|--------|-------|
| **Fraud Rate** | Flagged / Total transactions | < 0.5% | > 1% |
| **False Positive Rate** | Wrongly flagged / Total flagged | < 10% | > 20% |
| **Detection Time** | Time to flag suspicious activity | < 100ms | > 500ms |
| **Fraud Loss Rate** | Fraud amount / TPV | < 0.1% | > 0.2% |

### Risk Scoring Distribution

| Risk Score Range | Classification | Expected Distribution |
|-----------------|----------------|----------------------|
| 0-20 | Low Risk | 75-80% |
| 21-50 | Medium Risk | 15-20% |
| 51-70 | Elevated Risk | 3-5% |
| 71-100 | High Risk | 1-2% |

### Common Fraud Indicators

| Indicator | Description | Weight |
|-----------|-------------|--------|
| `unusual_amount` | Transaction > 3σ from user mean | 0.25 |
| `new_device` | Device not seen in 30 days | 0.20 |
| `unusual_location` | > 500km from typical location | 0.20 |
| `rapid_succession` | > 5 transactions in 5 minutes | 0.15 |
| `after_hours` | Transaction between 2-5 AM local | 0.10 |
| `velocity_breach` | Exceeded daily limit | 0.10 |

---

## 🏪 Tier 4: Merchant Metrics

### Merchant Health

| Metric | Definition | Benchmark |
|--------|-----------|-----------|
| **Merchant Revenue** | Sum of transaction amounts per merchant | Top 20% drive 80% revenue |
| **Transactions per Merchant** | Average transaction count | > 100/month for active |
| **Chargeback Rate** | Chargebacks / Transactions | < 1% |
| **Refund Rate** | Refunds / Transactions | < 5% |

### Merchant Category Performance

| Category | Avg Transaction | Fraud Rate | Growth |
|----------|----------------|------------|--------|
| Retail | $125 | 0.4% | +12% |
| Grocery | $65 | 0.2% | +8% |
| Restaurant | $35 | 0.3% | +15% |
| Travel | $450 | 0.8% | +20% |
| Entertainment | $25 | 0.5% | +25% |
| Utilities | $150 | 0.1% | +5% |
| Healthcare | $200 | 0.2% | +10% |

---

## 👤 Tier 5: User Analytics

### User Segmentation

| Segment | Criteria | % of Users | % of Revenue |
|---------|----------|------------|--------------|
| **VIP** | > $10K lifetime spend | 5% | 40% |
| **High Value** | $5K-$10K spend | 10% | 25% |
| **Regular** | $1K-$5K spend | 30% | 25% |
| **Light** | < $1K spend | 55% | 10% |

### RFM Analysis Framework

**Recency** (R): Days since last transaction
- Score 5: < 7 days
- Score 4: 7-14 days
- Score 3: 15-30 days
- Score 2: 31-60 days
- Score 1: > 60 days

**Frequency** (F): Transactions per month
- Score 5: > 20
- Score 4: 11-20
- Score 3: 5-10
- Score 2: 2-4
- Score 1: 1

**Monetary** (M): Average transaction value
- Score 5: > $500
- Score 4: $200-$500
- Score 3: $100-$200
- Score 2: $50-$100
- Score 1: < $50

### Cohort Retention Matrix

| Cohort | Month 0 | Month 1 | Month 2 | Month 3 | Month 6 | Month 12 |
|--------|---------|---------|---------|---------|---------|----------|
| Jan 24 | 100% | 65% | 55% | 50% | 40% | 30% |
| Feb 24 | 100% | 62% | 52% | 47% | 38% | - |
| Mar 24 | 100% | 68% | 58% | 53% | - | - |

---

## 🌍 Tier 6: Geographic Insights

### Regional Performance

| Region | TPV Share | Avg Transaction | Fraud Rate |
|--------|-----------|----------------|------------|
| North America | 45% | $120 | 0.4% |
| Europe | 30% | $95 | 0.3% |
| Asia Pacific | 15% | $65 | 0.5% |
| Latin America | 7% | $55 | 0.6% |
| Other | 3% | $45 | 0.8% |

### City-Level Analysis

Top 10 cities by transaction volume drive insights for market expansion.

---

## ⏰ Tier 7: Temporal Patterns

### Day of Week Distribution

```
Monday:    ████████████████ 16%
Tuesday:   █████████████████ 17%
Wednesday: ██████████████████ 18%
Thursday:  █████████████████ 17%
Friday:    ███████████████ 15%
Saturday:  ████████ 8%
Sunday:    █████████ 9%
```

### Hourly Transaction Volume

Peak hours (local time):
- **Primary Peak**: 12:00-14:00 (lunch transactions)
- **Secondary Peak**: 18:00-21:00 (evening shopping)
- **Low Activity**: 02:00-06:00 (fraud monitoring priority)

---

## 📐 Derived Metrics & Formulas

### Customer Lifetime Value (LTV)

```
LTV = (Average Transaction Value × Transactions per Month × Gross Margin)
      ÷ Monthly Churn Rate
```

### Net Promoter Score (NPS) Correlation

Track transaction health metrics against NPS:
- Failed transactions → -10 NPS points
- Fraud alerts → -5 NPS points  
- Successful refunds → +2 NPS points

### Payment Ecosystem Health Index

```
Health Index = (Approval Rate × 0.3) 
             + (1 - Fraud Rate) × 0.3
             + (1 - Refund Rate) × 0.2
             + (1 - Chargeback Rate) × 0.2
```

Target: > 0.90

---

## 🎯 Alerting Thresholds

### Critical Alerts (Immediate)

| Metric | Threshold | Notification |
|--------|-----------|--------------|
| Approval Rate | < 90% | PagerDuty |
| Fraud Rate | > 2% | PagerDuty + Slack |
| Processing Latency | > 10s | PagerDuty |
| Pipeline Failure | Any | PagerDuty |

### Warning Alerts (Within 1 hour)

| Metric | Threshold | Notification |
|--------|-----------|--------------|
| Approval Rate | < 95% | Slack |
| Fraud Rate | > 1% | Slack |
| DLQ Size | > 100 | Slack |
| TPV Drop | > 20% vs baseline | Email |

### Informational (Daily Digest)

| Metric | Condition | Report |
|--------|-----------|--------|
| New merchant signups | Daily count | Email |
| High-value transactions | > $5000 | Email |
| Geographic anomalies | New country activity | Email |

---

## 📊 Dashboard Requirements

### Executive Dashboard

1. **TPV Trend** (line chart, 30 days)
2. **Revenue vs Target** (gauge)
3. **Active Users** (big number with trend)
4. **Fraud Rate** (gauge with thresholds)
5. **Top Merchants** (table)
6. **Geographic Heatmap** (map)

### Operations Dashboard

1. **Real-time TPS** (live counter)
2. **Approval Rate** (gauge)
3. **Processing Latency** (histogram)
4. **Error Rate by Type** (pie chart)
5. **Pipeline Status** (status indicators)
6. **DLQ Trend** (area chart)

### Risk Dashboard

1. **Fraud Rate Trend** (line chart)
2. **Risk Score Distribution** (histogram)
3. **Top Fraud Indicators** (bar chart)
4. **High-Risk Transactions** (table)
5. **Geographic Risk Map** (choropleth)
6. **Velocity Breaches** (counter)

---

## 📈 Growth Levers

Based on FinStreamX analytics, key growth opportunities include:

1. **Payment Method Expansion**: Digital wallets growing 25% YoY
2. **Geographic Expansion**: APAC shows highest growth potential
3. **Merchant Acquisition**: Travel category has highest ATV
4. **User Activation**: 40% of signups never transact
5. **Retention Programs**: Target users with declining RFM scores
