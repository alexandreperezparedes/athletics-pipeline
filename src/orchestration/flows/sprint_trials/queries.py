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
            LookupStep(
                target="silver.athletes",
                left_on="athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
            ),
            CastStep([
                CastSpec("athlete_id",    "integer"),
                CastSpec("date",          "timestamp"),
                CastSpec("split_time",    "double"),
                CastSpec("finish_time",   "double"),
                CastSpec("start_distance", "double"),
                CastSpec("split_distance", "double"),
                CastSpec("end_distance",   "double"),
            ]),
            DeriveStep([
                DerivedSpec(
                    "test_name",
                    "CASE WHEN test_name IS NULL THEN NULL "
                    "ELSE concat(upper(substr(trim(test_name), 1, 1)), "
                    "lower(substr(trim(test_name), 2))) END",
                ),
            ]),
            SelectStep([
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ]),
        ],
    }
}
