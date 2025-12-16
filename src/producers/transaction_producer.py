"""
Kafka Producer for generating realistic fintech transaction events.

This module simulates a production transaction stream by generating
realistic financial transactions with proper distributions for:
- Transaction amounts (following real-world spending patterns)
- Merchant categories (weighted by typical consumer behavior)
- Geographic distribution (multi-region support)
- Fraud patterns (for testing detection systems)
"""

import json
import random
import time
import uuid
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Generator, Optional
import structlog
from kafka import KafkaProducer
from kafka.errors import KafkaError

from src.config import get_settings
from src.schemas.transaction import (
    TransactionEvent,
    TransactionType,
    TransactionStatus,
    PaymentMethod,
    Currency,
    MerchantCategory,
    GeoLocation,
    DeviceInfo,
)

logger = structlog.get_logger(__name__)


class TransactionProducer:
    """
    High-throughput Kafka producer for simulating fintech transaction streams.
    
    Features:
    - Realistic transaction amount distributions
    - Geographic diversity across regions
    - Configurable fraud injection for testing
    - Batched sending for performance
    """
    
    # Realistic merchant data for simulation
    MERCHANTS = {
        MerchantCategory.RETAIL: [
            ("MER001", "TechMart Electronics"),
            ("MER002", "Fashion Forward"),
            ("MER003", "Home Essentials"),
        ],
        MerchantCategory.GROCERY: [
            ("MER004", "Fresh Foods Market"),
            ("MER005", "Organic Valley"),
            ("MER006", "QuickMart"),
        ],
        MerchantCategory.RESTAURANT: [
            ("MER007", "Gourmet Kitchen"),
            ("MER008", "Fast Bites"),
            ("MER009", "Coffee Corner"),
        ],
        MerchantCategory.TRAVEL: [
            ("MER010", "SkyHigh Airlines"),
            ("MER011", "Global Hotels"),
            ("MER012", "RideShare Pro"),
        ],
        MerchantCategory.ENTERTAINMENT: [
            ("MER013", "StreamFlix"),
            ("MER014", "GameZone"),
            ("MER015", "Concert Hall"),
        ],
        MerchantCategory.UTILITIES: [
            ("MER016", "PowerGrid Energy"),
            ("MER017", "AquaServices"),
            ("MER018", "TeleCom Plus"),
        ],
        MerchantCategory.HEALTHCARE: [
            ("MER019", "PharmaCare"),
            ("MER020", "MedClinic"),
            ("MER021", "Wellness Center"),
        ],
        MerchantCategory.FINANCIAL_SERVICES: [
            ("MER022", "InsureCo"),
            ("MER023", "InvestFund"),
            ("MER024", "LoanDirect"),
        ],
        MerchantCategory.TECHNOLOGY: [
            ("MER025", "CloudServe"),
            ("MER026", "SoftwareSub"),
            ("MER027", "DevTools Inc"),
        ],
    }
    
    # Geographic regions for simulation
    REGIONS = [
        {"city": "New York", "country": "US", "region": "NY", "lat": 40.7128, "lon": -74.0060},
        {"city": "Los Angeles", "country": "US", "region": "CA", "lat": 34.0522, "lon": -118.2437},
        {"city": "London", "country": "GB", "region": "ENG", "lat": 51.5074, "lon": -0.1278},
        {"city": "Mumbai", "country": "IN", "region": "MH", "lat": 19.0760, "lon": 72.8777},
        {"city": "Tokyo", "country": "JP", "region": "TK", "lat": 35.6762, "lon": 139.6503},
        {"city": "Sydney", "country": "AU", "region": "NSW", "lat": -33.8688, "lon": 151.2093},
        {"city": "Toronto", "country": "CA", "region": "ON", "lat": 43.6532, "lon": -79.3832},
        {"city": "Frankfurt", "country": "DE", "region": "HE", "lat": 50.1109, "lon": 8.6821},
    ]
    
    # Amount distributions by category (mean, std_dev)
    AMOUNT_DISTRIBUTIONS = {
        MerchantCategory.RETAIL: (150.0, 100.0),
        MerchantCategory.GROCERY: (75.0, 40.0),
        MerchantCategory.RESTAURANT: (45.0, 30.0),
        MerchantCategory.TRAVEL: (350.0, 200.0),
        MerchantCategory.ENTERTAINMENT: (25.0, 15.0),
        MerchantCategory.UTILITIES: (120.0, 50.0),
        MerchantCategory.HEALTHCARE: (200.0, 150.0),
        MerchantCategory.FINANCIAL_SERVICES: (500.0, 300.0),
        MerchantCategory.TECHNOLOGY: (80.0, 60.0),
    }
    
    # Category weights (probability distribution)
    CATEGORY_WEIGHTS = {
        MerchantCategory.RETAIL: 0.20,
        MerchantCategory.GROCERY: 0.18,
        MerchantCategory.RESTAURANT: 0.15,
        MerchantCategory.TRAVEL: 0.08,
        MerchantCategory.ENTERTAINMENT: 0.12,
        MerchantCategory.UTILITIES: 0.10,
        MerchantCategory.HEALTHCARE: 0.07,
        MerchantCategory.FINANCIAL_SERVICES: 0.05,
        MerchantCategory.TECHNOLOGY: 0.05,
    }
    
    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        topic: Optional[str] = None,
        num_users: int = 1000,
        fraud_rate: float = 0.02,
    ):
        """
        Initialize the transaction producer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Target Kafka topic
            num_users: Number of simulated users
            fraud_rate: Percentage of fraudulent transactions (0.0-1.0)
        """
        self.settings = get_settings()
        self.bootstrap_servers = bootstrap_servers or self.settings.kafka.bootstrap_servers
        self.topic = topic or self.settings.kafka.topic_transactions
        self.num_users = num_users
        self.fraud_rate = fraud_rate
        
        # Generate user pool
        self.users = [f"USR{str(i).zfill(6)}" for i in range(1, num_users + 1)]
        
        # Initialize producer (lazy)
        self._producer: Optional[KafkaProducer] = None
        
        logger.info(
            "TransactionProducer initialized",
            bootstrap_servers=self.bootstrap_servers,
            topic=self.topic,
            num_users=num_users,
            fraud_rate=fraud_rate,
        )
    
    @property
    def producer(self) -> KafkaProducer:
        """Lazy initialization of Kafka producer."""
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
                linger_ms=10,
                batch_size=16384,
            )
        return self._producer
    
    def _generate_amount(self, category: MerchantCategory) -> Decimal:
        """Generate realistic transaction amount based on category."""
        mean, std = self.AMOUNT_DISTRIBUTIONS[category]
        amount = max(0.01, random.gauss(mean, std))
        return Decimal(str(round(amount, 2)))
    
    def _select_category(self) -> MerchantCategory:
        """Select merchant category based on weighted distribution."""
        categories = list(self.CATEGORY_WEIGHTS.keys())
        weights = list(self.CATEGORY_WEIGHTS.values())
        return random.choices(categories, weights=weights, k=1)[0]
    
    def _generate_location(self) -> GeoLocation:
        """Generate random geographic location."""
        region = random.choice(self.REGIONS)
        # Add small random offset to coordinates
        lat_offset = random.uniform(-0.1, 0.1)
        lon_offset = random.uniform(-0.1, 0.1)
        
        return GeoLocation(
            latitude=region["lat"] + lat_offset,
            longitude=region["lon"] + lon_offset,
            city=region["city"],
            country=region["country"],
            region=region["region"],
        )
    
    def _generate_device_info(self, is_fraud: bool = False) -> DeviceInfo:
        """Generate device information."""
        device_types = ["mobile", "desktop", "tablet", "pos_terminal"]
        device_type = random.choice(device_types)
        
        # Fraudulent transactions often use new device IDs
        if is_fraud:
            device_id = f"DEV{uuid.uuid4().hex[:12].upper()}"
        else:
            device_id = f"DEV{random.randint(100000, 999999)}"
        
        return DeviceInfo(
            device_id=device_id,
            device_type=device_type,
            ip_address=f"{random.randint(1,255)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(0,255)}",
        )
    
    def _get_currency_for_region(self, country: str) -> Currency:
        """Get appropriate currency for region."""
        currency_map = {
            "US": Currency.USD,
            "GB": Currency.GBP,
            "IN": Currency.INR,
            "JP": Currency.JPY,
            "AU": Currency.AUD,
            "CA": Currency.CAD,
            "DE": Currency.EUR,
        }
        return currency_map.get(country, Currency.USD)
    
    def _inject_fraud_patterns(
        self,
        transaction: TransactionEvent,
    ) -> TransactionEvent:
        """Inject fraud patterns for testing detection systems."""
        fraud_patterns = [
            "unusual_amount",
            "new_device",
            "unusual_location",
            "rapid_succession",
            "after_hours",
        ]
        
        pattern = random.choice(fraud_patterns)
        
        if pattern == "unusual_amount":
            # Unusually high amount
            transaction.amount = Decimal(str(random.uniform(5000, 50000)))
            transaction.fraud_indicators.append("unusual_amount")
        
        elif pattern == "new_device":
            transaction.device_info = DeviceInfo(
                device_id=f"NEW{uuid.uuid4().hex[:12].upper()}",
                device_type="mobile",
            )
            transaction.fraud_indicators.append("new_device")
        
        elif pattern == "unusual_location":
            # Transaction from unusual location
            transaction.location = GeoLocation(
                latitude=random.uniform(-60, 60),
                longitude=random.uniform(-180, 180),
                country="XX",
            )
            transaction.fraud_indicators.append("unusual_location")
        
        elif pattern == "rapid_succession":
            transaction.fraud_indicators.append("rapid_succession")
        
        elif pattern == "after_hours":
            # Transaction at unusual hour (2-5 AM)
            hour = random.randint(2, 5)
            transaction.event_timestamp = transaction.event_timestamp.replace(hour=hour)
            transaction.fraud_indicators.append("after_hours")
        
        transaction.is_flagged = True
        transaction.risk_score = random.uniform(70, 100)
        
        return transaction
    
    def generate_transaction(self) -> TransactionEvent:
        """Generate a single realistic transaction."""
        # Select category and merchant
        category = self._select_category()
        merchants = self.MERCHANTS.get(category, [("MER999", "Unknown")])
        merchant_id, merchant_name = random.choice(merchants)
        
        # Generate location and currency
        location = self._generate_location()
        currency = self._get_currency_for_region(location.country)
        
        # Determine if this is a fraudulent transaction
        is_fraud = random.random() < self.fraud_rate
        
        # Select transaction type (weighted towards purchases)
        tx_type_weights = [0.70, 0.10, 0.10, 0.05, 0.05]
        tx_types = list(TransactionType)
        transaction_type = random.choices(tx_types, weights=tx_type_weights, k=1)[0]
        
        # Select payment method
        payment_method = random.choice(list(PaymentMethod))
        
        # Generate base transaction
        transaction = TransactionEvent(
            transaction_id=str(uuid.uuid4()),
            user_id=random.choice(self.users),
            merchant_id=merchant_id,
            amount=self._generate_amount(category),
            currency=currency,
            transaction_type=transaction_type,
            payment_method=payment_method,
            status=TransactionStatus.COMPLETED,
            event_timestamp=datetime.utcnow(),
            merchant_category=category,
            merchant_name=merchant_name,
            location=location,
            device_info=self._generate_device_info(is_fraud),
            risk_score=random.uniform(0, 30) if not is_fraud else None,
        )
        
        # Inject fraud patterns if applicable
        if is_fraud:
            transaction = self._inject_fraud_patterns(transaction)
        
        return transaction
    
    def generate_batch(self, size: int = 100) -> list[TransactionEvent]:
        """Generate a batch of transactions."""
        return [self.generate_transaction() for _ in range(size)]
    
    def stream_transactions(
        self,
        rate_per_second: float = 10.0,
        duration_seconds: Optional[int] = None,
    ) -> Generator[TransactionEvent, None, None]:
        """
        Generate continuous stream of transactions.
        
        Args:
            rate_per_second: Target transactions per second
            duration_seconds: Total duration (None for infinite)
            
        Yields:
            TransactionEvent objects
        """
        interval = 1.0 / rate_per_second
        start_time = time.time()
        count = 0
        
        while True:
            if duration_seconds and (time.time() - start_time) > duration_seconds:
                logger.info(
                    "Stream duration completed",
                    transactions_generated=count,
                    duration_seconds=duration_seconds,
                )
                break
            
            transaction = self.generate_transaction()
            yield transaction
            count += 1
            
            # Log progress periodically
            if count % 1000 == 0:
                elapsed = time.time() - start_time
                actual_rate = count / elapsed if elapsed > 0 else 0
                logger.info(
                    "Stream progress",
                    transactions_generated=count,
                    elapsed_seconds=round(elapsed, 2),
                    actual_rate=round(actual_rate, 2),
                )
            
            # Rate limiting
            time.sleep(interval)
    
    def send_transaction(self, transaction: TransactionEvent) -> bool:
        """
        Send a single transaction to Kafka.
        
        Args:
            transaction: Transaction to send
            
        Returns:
            True if successful, False otherwise
        """
        try:
            future = self.producer.send(
                self.topic,
                key=transaction.user_id,
                value=transaction.to_dict(),
            )
            # Wait for acknowledgment (or timeout)
            future.get(timeout=10)
            return True
        except KafkaError as e:
            logger.error(
                "Failed to send transaction",
                transaction_id=transaction.transaction_id,
                error=str(e),
            )
            return False
    
    def send_batch(self, transactions: list[TransactionEvent]) -> tuple[int, int]:
        """
        Send a batch of transactions to Kafka.
        
        Args:
            transactions: List of transactions to send
            
        Returns:
            Tuple of (successful_count, failed_count)
        """
        success = 0
        failed = 0
        
        for transaction in transactions:
            if self.send_transaction(transaction):
                success += 1
            else:
                failed += 1
        
        # Flush to ensure all messages are sent
        self.producer.flush()
        
        logger.info(
            "Batch send completed",
            success=success,
            failed=failed,
            total=len(transactions),
        )
        
        return success, failed
    
    def run(
        self,
        rate_per_second: float = 10.0,
        duration_seconds: Optional[int] = None,
    ):
        """
        Run the producer, continuously sending transactions to Kafka.
        
        Args:
            rate_per_second: Target transactions per second
            duration_seconds: Total duration (None for infinite)
        """
        logger.info(
            "Starting transaction producer",
            rate_per_second=rate_per_second,
            duration_seconds=duration_seconds,
        )
        
        try:
            for transaction in self.stream_transactions(rate_per_second, duration_seconds):
                self.send_transaction(transaction)
        except KeyboardInterrupt:
            logger.info("Producer stopped by user")
        finally:
            self.close()
    
    def close(self):
        """Close the Kafka producer connection."""
        if self._producer:
            self._producer.flush()
            self._producer.close()
            self._producer = None
            logger.info("Producer connection closed")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def main():
    """CLI entry point for running the producer."""
    import click
    
    @click.command()
    @click.option("--rate", default=10.0, help="Transactions per second")
    @click.option("--duration", default=None, type=int, help="Duration in seconds")
    @click.option("--users", default=1000, help="Number of simulated users")
    @click.option("--fraud-rate", default=0.02, help="Fraud rate (0.0-1.0)")
    def run_producer(rate: float, duration: Optional[int], users: int, fraud_rate: float):
        """Run the FinStreamX transaction producer."""
        producer = TransactionProducer(
            num_users=users,
            fraud_rate=fraud_rate,
        )
        producer.run(rate_per_second=rate, duration_seconds=duration)
    
    run_producer()


if __name__ == "__main__":
    main()
