"""Distributed sports feed ingestion reference implementation."""
from .models import RawEnvelope, CanonicalEvent, IngestionResult
from .pipeline import IngestionPipeline
__all__ = ["RawEnvelope", "CanonicalEvent", "IngestionResult", "IngestionPipeline"]
