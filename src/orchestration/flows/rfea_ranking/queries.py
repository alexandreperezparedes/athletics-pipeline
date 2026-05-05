"""RFEA ranking - step definitions per layer."""

from ....etl.steps import CastSpec, CastStep, RenameStep, SelectStep


RFEA_SOURCE_TO_ENGLISH: dict[str, str] = {
    "MARCA": "performance_mark",
    "ST": "reaction_time",
    "VIENTO": "wind",
    "F.N.": "birth_date",
    "PAÍS": "country",
    "FED.": "federation",
    "CLUB": "club",
    "CAMPEONATO": "championship",
    "POS.": "position",
    "CIUDAD": "city",
    "FECHA": "event_date",
}


RFEA_RANKING_STEPS: dict = {
    "rfea_ranking": {
        "silver": [
            RenameStep(RFEA_SOURCE_TO_ENGLISH),
            CastStep(
                [
                    CastSpec("position", "int"),
                    CastSpec("event_date", "date"),
                    CastSpec("birth_date", "date"),
                ]
            ),
            SelectStep(
                [
                    "athlete_name",
                    "event_name",
                    "performance_mark",
                    "reaction_time",
                    "wind",
                    "birth_date",
                    "country",
                    "federation",
                    "club",
                    "championship",
                    "position",
                    "city",
                    "event_date",
                    "source_url",
                    "page_number",
                    "filters",
                    "fetched_at",
                    "scope_key",
                    "row_hash",
                ]
            ),
        ],
        "gold": [
            SelectStep(
                [
                    "athlete_name",
                    "event_name",
                    "performance_mark",
                    "reaction_time",
                    "wind",
                    "birth_date",
                    "country",
                    "federation",
                    "club",
                    "championship",
                    "position",
                    "city",
                    "event_date",
                ]
            )
        ],
    }
}
