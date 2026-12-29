"""Custom exceptions for pipeline processing failures."""


class PipelineError(Exception):
    """Base exception for expected pipeline failures."""


class DataIngestionError(PipelineError):
    """Raised when source ingestion cannot complete safely."""


class DataQualityError(PipelineError):
    """Raised when data quality requirements are violated."""
