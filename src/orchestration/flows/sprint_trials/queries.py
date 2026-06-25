"""Sprint Trials — step definitions per layer."""
from ....etl.steps import (
    CastSpec, CastStep, DerivedSpec, DeriveStep, LookupStep, RenameStep, SelectStep,
)

DISTANCE_MAP: dict[str, tuple[int, int, int]] = {
    "tabla": (-20, -10, 0),
}

SPRINT_TRIALS_STEPS: dict = {
    "sprint_trials": {
        "silver": [
            RenameStep({"Date": "date", "Split": "split_time", "Finish": "finish_time"}),
            CastStep([
                CastSpec("date",        "timestamp"),
                CastSpec("split_time",  "double"),
                CastSpec("finish_time", "double"),
            ]),
            SelectStep([
                "date", "split_time", "finish_time",
                "athlete_name", "test_name",
                "start_distance", "split_distance", "end_distance",
            ]),
        ],
        "gold": [
            DeriveStep([
                DerivedSpec("test_name", "CASE WHEN test_name IS NULL THEN NULL ELSE concat(upper(substr(trim(test_name), 1, 1)), lower(substr(trim(test_name), 2))) END"),
                DerivedSpec("second_split_time",       "finish_time - split_time"),
                DerivedSpec("first_segment_distance",  "split_distance - start_distance"),
                DerivedSpec("second_segment_distance", "end_distance - split_distance"),
                DerivedSpec("total_distance",          "end_distance - start_distance"),
                DerivedSpec("velocity_split",          "first_segment_distance / split_time"),
                DerivedSpec("velocity_finish",         "second_segment_distance / second_split_time"),
                DerivedSpec("velocity_average",        "total_distance / finish_time"),
                DerivedSpec("acceleration",            "(velocity_finish - velocity_split) / (finish_time / 2)"),  # delta between segment midpoints = finish_time/2 (exact)
                DerivedSpec("split_ratio",             "split_time / finish_time"),
                DerivedSpec("velocity_gain",           "velocity_finish - velocity_split"),
                DerivedSpec("velocity_gain_pct",       "(velocity_finish - velocity_split) / velocity_split * 100"),
                DerivedSpec("acceleration_from_rest_split", "CASE WHEN ABS(start_distance) <= 1 THEN 2 * first_segment_distance / (split_time * split_time) ELSE NULL END"),  # d = ½at² → a = 2d/t², first segment only
                DerivedSpec("acceleration_from_rest_full",  "CASE WHEN ABS(start_distance) <= 1 THEN 2 * total_distance / (finish_time * finish_time) ELSE NULL END"),  # same formula over full run
            ]),
            LookupStep(
                target="silver.athletes",
                left_on="athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
            ),
            SelectStep([
                "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
                "second_split_time", "first_segment_distance", "second_segment_distance", "total_distance",
                "velocity_split", "velocity_finish", "velocity_average",
                "acceleration", "split_ratio", "velocity_gain", "velocity_gain_pct",
                "acceleration_from_rest_split", "acceleration_from_rest_full",
                "athlete_id",
            ]),
        ],
    }
}
