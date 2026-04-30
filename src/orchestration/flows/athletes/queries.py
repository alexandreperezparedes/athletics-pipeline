"""Athletes — step definitions per layer."""
try:
    from ....etl.steps import CastSpec, CastStep
except Exception:
    from src.etl.steps import CastSpec, CastStep  # type: ignore


ATHLETES_STEPS: dict = {
    "athletes": {
        "silver": [],
        "gold": [
            CastStep([
                CastSpec("id",   "integer"),
                CastSpec("year", "integer"),
            ]),
        ],
    },
}
