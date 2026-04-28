"""Athletes — step definitions per layer."""
from ....etl.steps import CastSpec, CastStep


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
