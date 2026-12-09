import os
from pathlib import Path

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")
CATALOG_DIR = Path(__file__).parent.parent / "catalog"
CATALOG_PATH = CATALOG_DIR / "catalog.parquet"
RATES_PATH = CATALOG_DIR / "rates.json"
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "50"))
ACTIVE_USERS = int(os.getenv("ACTIVE_USERS", "200"))
RANDOM_SEED = int(os.getenv("RANDOM_SEED") or 0) or None
DIRTY_RATE = float(os.getenv("DIRTY_RATE", "0.075"))
