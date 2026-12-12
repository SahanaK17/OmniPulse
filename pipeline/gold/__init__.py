"""Gold layer: Star Schema dimensional modeling (fact_orders + 5 dimensions)."""

from pipeline.gold.builder import GoldBuildSummary, GoldBuilder

__all__ = ["GoldBuildSummary", "GoldBuilder"]
