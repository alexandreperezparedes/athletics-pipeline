"""Sprint Trials — step definitions per layer.

CSV source schema (from data/raw/sprint_trials/):
    Date     — session datetime string
    Split    — split time in seconds (string → double)
    Finish   — finish time in seconds (string → double)
    Comment  — "<athlete_name> <start>-<split>-<end>" e.g. "Martin 70-71-150"

Silver produces:
    Date, split_time, finish_time, Comment,
    athlete_name, start_distance, split_distance, end_distance
"""
try:
    from ....etl.steps import CastSpec, CastStep, DerivedSpec, DeriveStep
except Exception:
    from src.etl.steps import CastSpec, CastStep, DerivedSpec, DeriveStep  # type: ignore

_COMMENT_PATTERN = r"^(.+?)[ \t]+([0-9]+)-([0-9]+)-([0-9]+)$"

SPRINT_TRIALS_STEPS: dict = {
    "sprint_trials": {
        "silver": [
            CastStep([
                CastSpec("Split",  "double", "split_time"),
                CastSpec("Finish", "double", "finish_time"),
            ]),
            DeriveStep([
                DerivedSpec("athlete_name",    f"regexp_extract(Comment, '{_COMMENT_PATTERN}', 1)"),
                DerivedSpec("start_distance",  f"cast(regexp_extract(Comment, '{_COMMENT_PATTERN}', 2) as integer)"),
                DerivedSpec("split_distance",  f"cast(regexp_extract(Comment, '{_COMMENT_PATTERN}', 3) as integer)"),
                DerivedSpec("end_distance",    f"cast(regexp_extract(Comment, '{_COMMENT_PATTERN}', 4) as integer)"),
            ]),
        ],
        "gold": [],
    }
}
