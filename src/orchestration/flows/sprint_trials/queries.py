"""Sprint Trials — step definitions per layer."""
try:
    from ....etl.steps import CastSpec, CastStep
except Exception:
    from src.etl.steps import CastSpec, CastStep  # type: ignore

TABLA_DISTANCE_MAP: dict[str, tuple[int, int, int]] = {
    "tabla": (-20, -10, 0),
}

SPRINT_TRIALS_STEPS: dict = {
    "sprint_trials": {
        "silver": [
            CastStep([
                CastSpec("Split",  "double", "split_time"),
                CastSpec("Finish", "double", "finish_time"),
            ]),
        ],
        "gold": [],
    }
}
