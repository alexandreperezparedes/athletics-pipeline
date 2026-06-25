"""Build the Gold sprint trial and segment DataFrames."""
from __future__ import annotations

import logging

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

from ....etl.steps import GenerateIdStep


logger = logging.getLogger(__name__)
MAX_INVALID_LOG_ROWS = 20

TRIAL_COLUMNS = [
    "trial_id",
    "athlete_id",
    "date",
    "test_name",
    "start_distance",
    "end_distance",
    "checkpoint_count",
]

SEGMENT_COLUMNS = [
    "segment_id",
    "trial_id",
    "start_checkpoint_index",
    "end_checkpoint_index",
    "segment_index",
    "start_distance",
    "end_distance",
    "segment_distance",
    "segment_time",
    "segment_type",
    "average_velocity",
    "acceleration_from_rest",
    "velocity_gain_previous",
    "velocity_gain_previous_pct",
    "velocity_gain_prior_average",
    "is_adjacent",
    "is_full_trial",
]


def _invalid_reason() -> sf.Column:
    split_distance_missing = sf.col("split_distance").isNull()
    split_time_missing = sf.col("split_time").isNull()
    has_split = ~split_distance_missing & ~split_time_missing
    rules = [
        (
            sf.col("start_distance").isNull() | sf.col("end_distance").isNull(),
            "start/end distances must be non-null",
        ),
        (
            sf.col("start_distance") >= sf.col("end_distance"),
            "end distance must be greater than start distance",
        ),
        (sf.col("finish_time").isNull(), "finish_time must be non-null"),
        (sf.col("finish_time") < 0, "finish_time must be non-negative"),
        (
            split_distance_missing != split_time_missing,
            "split distance/time must both be null or present",
        ),
        (
            has_split
            & ~(
                (sf.col("start_distance") < sf.col("split_distance"))
                & (sf.col("split_distance") < sf.col("end_distance"))
            ),
            "split distance must be strictly between start and end",
        ),
        (
            has_split
            & (
                (sf.col("split_time") < 0)
                | (sf.col("split_time") > sf.col("finish_time"))
            ),
            "split_time must be between zero and finish_time",
        ),
    ]
    reason = sf.when(rules[0][0], sf.lit(rules[0][1]))
    for condition, message in rules[1:]:
        reason = reason.when(condition, sf.lit(message))
    return reason


def _log_invalid_trials(invalid: DataFrame) -> None:
    reason_counts = invalid.groupBy("_invalid_reason").count().collect()
    invalid_count = sum(row["count"] for row in reason_counts)
    if not invalid_count:
        return

    for row in reason_counts:
        logger.warning(
            "[sprint_trials] rejected %s row(s): %s",
            row["count"],
            row["_invalid_reason"],
        )

    sample_rows = (
        invalid.select("athlete_id", "date", "_invalid_reason")
        .limit(MAX_INVALID_LOG_ROWS)
        .collect()
    )
    for row in sample_rows:
        logger.warning(
            "[sprint_trials] rejected athlete_id=%s date=%s: %s",
            row["athlete_id"],
            row["date"],
            row["_invalid_reason"],
        )

    omitted = invalid_count - len(sample_rows)
    if omitted:
        logger.warning(
            "[sprint_trials] %s additional invalid row(s) omitted",
            omitted,
        )


def _validate_trials(df: DataFrame) -> DataFrame:
    checked = df.withColumn("_invalid_reason", _invalid_reason())
    invalid = checked.filter(sf.col("_invalid_reason").isNotNull())
    _log_invalid_trials(invalid)
    return checked.filter(sf.col("_invalid_reason").isNull()).drop("_invalid_reason")


def _build_trials(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    has_split = sf.col("split_distance").isNotNull()
    canonical = (
        df.withColumn(
            "_checkpoint_distances",
            sf.when(
                has_split,
                sf.array("start_distance", "split_distance", "end_distance"),
            ).otherwise(sf.array("start_distance", "end_distance")),
        )
        .withColumn(
            "_checkpoint_times",
            sf.when(
                has_split,
                sf.array(sf.lit(0.0), "split_time", "finish_time"),
            ).otherwise(sf.array(sf.lit(0.0), "finish_time")),
        )
        .withColumn(
            "checkpoint_count",
            sf.size("_checkpoint_distances").cast("int"),
        )
        .withColumn("_date_epoch", sf.col("date").cast("double"))
    )
    canonical = GenerateIdStep(
        [
            "athlete_id",
            "_date_epoch",
            "test_name",
            "_checkpoint_distances",
            "_checkpoint_times",
        ],
        "trial_id",
    ).run(canonical, "sprint_trials")
    trials = canonical.select(
        "trial_id",
        sf.col("athlete_id").cast("int").alias("athlete_id"),
        sf.col("date").cast("timestamp").alias("date"),
        "test_name",
        sf.col("start_distance").cast("double").alias("start_distance"),
        sf.col("end_distance").cast("double").alias("end_distance"),
        "checkpoint_count",
    )
    return canonical, trials


def _build_intervals(df: DataFrame) -> DataFrame:
    intervals = (
        df.withColumn(
            "start_checkpoint_index",
            sf.explode(
                sf.sequence(
                    sf.lit(0),
                    sf.col("checkpoint_count") - 2,
                )
            ),
        )
        .withColumn(
            "end_checkpoint_index",
            sf.explode(
                sf.sequence(
                    sf.col("start_checkpoint_index") + 1,
                    sf.col("checkpoint_count") - 1,
                )
            ),
        )
        .withColumn(
            "start_distance",
            sf.element_at(
                "_checkpoint_distances",
                sf.col("start_checkpoint_index") + 1,
            ),
        )
        .withColumn(
            "end_distance",
            sf.element_at(
                "_checkpoint_distances",
                sf.col("end_checkpoint_index") + 1,
            ),
        )
        .withColumn(
            "_start_time",
            sf.element_at(
                "_checkpoint_times",
                sf.col("start_checkpoint_index") + 1,
            ),
        )
        .withColumn(
            "_end_time",
            sf.element_at(
                "_checkpoint_times",
                sf.col("end_checkpoint_index") + 1,
            ),
        )
        .withColumn(
            "is_adjacent",
            sf.col("end_checkpoint_index") - sf.col("start_checkpoint_index") == 1,
        )
        .withColumn(
            "is_full_trial",
            (sf.col("start_checkpoint_index") == 0)
            & (sf.col("end_checkpoint_index") == sf.col("checkpoint_count") - 1),
        )
        .withColumn(
            "segment_index",
            sf.when(sf.col("is_full_trial"), 0)
            .when(sf.col("is_adjacent"), sf.col("end_checkpoint_index"))
            .cast("int"),
        )
    )
    return GenerateIdStep(
        ["trial_id", "start_checkpoint_index", "end_checkpoint_index"],
        "segment_id",
    ).run(intervals, "sprint_segments")


def _calculate_metrics(segments: DataFrame) -> DataFrame:
    protocol_is_flying = (
        sf.lower(sf.col("test_name")).contains("lanzada")
        | sf.lower(sf.col("test_name")).contains("tabla")
    )
    segments = (
        segments.withColumn(
            "segment_distance",
            (sf.col("end_distance") - sf.col("start_distance")).cast("double"),
        )
        .withColumn(
            "segment_time",
            (sf.col("_end_time") - sf.col("_start_time")).cast("double"),
        )
        .withColumn(
            "segment_type",
            sf.when(
                (sf.col("start_checkpoint_index") > 0) | protocol_is_flying,
                "Flying",
            ).otherwise("Standing"),
        )
        .withColumn(
            "average_velocity",
            sf.when(
                sf.col("segment_time") > 0,
                sf.col("segment_distance") / sf.col("segment_time"),
            ).cast("double"),
        )
        .withColumn(
            "acceleration_from_rest",
            sf.when(
                (sf.col("segment_type") == "Standing")
                & (sf.col("segment_time") > 0),
                2.0
                * sf.col("segment_distance")
                / (sf.col("segment_time") * sf.col("segment_time")),
            ).cast("double"),
        )
    )

    adjacent = (
        segments.filter(sf.col("is_adjacent"))
        .withColumn(
            "_previous_velocity",
            sf.lag("average_velocity").over(
                Window.partitionBy("trial_id").orderBy("start_checkpoint_index")
            ),
        )
        .withColumn(
            "_prior_average_velocity",
            sf.when(
                (sf.col("start_checkpoint_index") > 0)
                & (sf.col("_start_time") > 0),
                (
                    sf.col("start_distance")
                    - sf.element_at("_checkpoint_distances", 1)
                )
                / sf.col("_start_time"),
            ),
        )
        .select(
            "segment_id",
            (
                sf.col("average_velocity") - sf.col("_previous_velocity")
            ).alias("velocity_gain_previous"),
            sf.when(
                sf.col("_previous_velocity") != 0,
                (
                    (sf.col("average_velocity") - sf.col("_previous_velocity"))
                    / sf.col("_previous_velocity")
                )
                * 100.0,
            ).alias("velocity_gain_previous_pct"),
            (
                sf.col("average_velocity") - sf.col("_prior_average_velocity")
            ).alias("velocity_gain_prior_average"),
        )
    )
    return segments.join(adjacent, on="segment_id", how="left").select(
        *SEGMENT_COLUMNS
    )


def build_sprint_gold(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return Gold sprint trial rows and every ordered checkpoint interval."""
    canonical, trials = _build_trials(_validate_trials(df))
    segments = _calculate_metrics(_build_intervals(canonical))
    return trials, segments
