from typing import List

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame

from ..connectors.sinks.delta import DeltaSink
from .steps import _normalize_column


def validate_mapping_dimension(mapping: DataFrame) -> None:
    """Validate mapping-table content before it is persisted."""
    required = {"accepted_value", "is_default"}
    missing = required - set(mapping.columns)
    if missing:
        raise ValueError(f"Mapping dimension columns missing: {sorted(missing)}")

    defaults = mapping.filter(sf.col("is_default")).collect()
    if len(defaults) != 1:
        raise ValueError("Mapping dimension must have exactly one default row")
    if defaults[0]["accepted_value"] is not None:
        raise ValueError("Mapping dimension default accepted_value must be null")
    if mapping.filter(~sf.col("is_default") & sf.col("accepted_value").isNull()).limit(1).count():
        raise ValueError("Mapping dimension non-default accepted_value must not be null")

    normalized = "__mapping_dimension_normalized"
    duplicate = (
        mapping.filter(~sf.col("is_default"))
        .withColumn(normalized, _normalize_column(sf.col("accepted_value")))
        .groupBy(normalized)
        .count()
        .filter(sf.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicate:
        raise ValueError("Mapping dimension normalized accepted_value must be unique")


def write_mapping_dimension(
    mapping: DataFrame,
    table: str,
    mode: str = "overwrite",
    partition_by: str | List[str] | None = None,
) -> str:
    """Validate and persist a mapping dimension."""
    validate_mapping_dimension(mapping)
    return DeltaSink().run(mapping, table=table, mode=mode, partition_by=partition_by)
