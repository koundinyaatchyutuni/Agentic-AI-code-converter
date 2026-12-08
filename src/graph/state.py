# from typing import TypedDict
from pydantic import BaseModel

class ConverterState(BaseModel):
    """
    Shared state for the Hive-to-BigQuery conversion graph.

    Attributes:
        file_name: Name of the source Hive SQL file.
        original_sql: Original Hive SQL query.
        converted_sql: Generated BigQuery SQL query.
        conversion_error: Error during conversion, if any.
        validation_error: Validation error, if any.
        retry_count: Number of conversion attempts.
        is_valid: Whether the converted SQL is valid.
        status: Current processing status.
    """

    file_name: str
    original_sql: str
    converted_sql: str
    conversion_error: str | None
    validation_error: str | None
    retry_count: int
    is_valid: bool
    status: str