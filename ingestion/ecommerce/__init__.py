"""E-commerce ingestion and synthetic dataset generation modules."""

from ingestion.ecommerce.generator import SyntheticDataConfig, generate_ecommerce_dataset
from ingestion.ecommerce.ingestor import EcommerceIngestor, IngestionResult

__all__ = [
    "SyntheticDataConfig",
    "generate_ecommerce_dataset",
    "EcommerceIngestor",
    "IngestionResult",
]
