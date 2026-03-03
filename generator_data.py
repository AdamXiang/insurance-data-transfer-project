import random
import time
import logging
from typing import Dict, Any, Tuple
import pymongo
from faker import Faker
from pymongo.collection import Collection
from pymongo.errors import PyMongoError
from config import configurations

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def generate_insurance_record(fake: Faker) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Generates a synthetic customer and a related claim record.

    Args:
        fake (Faker): An instance of the Faker library for data generation.

    Returns:
        Tuple[Dict[str, Any], Dict[str, Any]]: A tuple containing (customer_data, claim_data).
    """
    customer_id = f"CUST-{random.randint(100, 999)}"

    customer = {
        "customer_id": customer_id,
        "name": fake.name(),
        "state": fake.state_abbr(),
        "policy_type": random.choice(["Auto", "Home", "Health"])
    }

    claim = {
        "claim_id": f"CLM-{random.randint(1000, 9999)}",
        "customer_id": customer_id,
        "date": fake.date_between(start_date='-1y', end_date='today').isoformat(),
        "amount": round(random.uniform(100, 20000), 2),
        "claim_type": random.choice(["Accident", "Theft", "Fire"]),
        "is_fraud": random.random() < 0.05
    }

    return customer, claim


def ingest_data_to_mongodb(
        customers_col: Collection,
        claims_col: Collection,
        customer_data: Dict[str, Any],
        claim_data: Dict[str, Any]
) -> None:
    """
    Inserts customer and claim records into their respective MongoDB collections.

    Args:
        customers_col (Collection): PyMongo collection object for customers.
        claims_col (Collection): PyMongo collection object for claims.
        customer_data (Dict[str, Any]): The customer dictionary to insert.
        claim_data (Dict[str, Any]): The claim dictionary to insert.

    Raises:
        PyMongoError: If there's an issue with the database insertion.
    """
    try:
        customers_col.insert_one(customer_data)
        claims_col.insert_one(claim_data)
        logger.info(f"Successfully inserted claim {claim_data['claim_id']} for customer {customer_data['customer_id']}")
    except PyMongoError as e:
        logger.error(f"Failed to insert data into MongoDB: {e}")
        raise


def run_simulation(connection_string: str, interval: int = 2) -> None:
    """
    Orchestrates the continuous generation and ingestion of insurance data.

    Args:
        connection_string (str): The MongoDB Atlas connection string.
        interval (int, optional): Seconds to wait between iterations. Defaults to 2.
    """
    fake = Faker()

    try:
        # Initialize client and connect to the db
        client = pymongo.MongoClient(connection_string)
        db = client["insurance"]
        customers_col = db["customers"]
        claims_col = db["claims"]

        logger.info("Connected to MongoDB Atlas. Starting data simulation...")

        while True:
            # 1. 生成資料
            customer, claim = generate_insurance_record(fake)

            # 2. 寫入資料
            ingest_data_to_mongodb(customers_col, claims_col, customer, claim)

            # 3. 等待下一次迭代
            time.sleep(interval)

    except KeyboardInterrupt:
        logger.info("Simulation stopped by user.")
    except Exception as e:
        logger.critical(f"Unexpected error in simulation loop: {e}")
    finally:
        client.close()
        logger.info("MongoDB connection closed.")


if __name__ == "__main__":
    # 建議從環境變數或 config 讀取，避免硬編碼
    URI = configurations['CONNECTION_STRING']
    run_simulation(URI)