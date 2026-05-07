"""RFEA ranking - step definitions per layer."""

from ....etl.steps import CastSpec, CastStep, DerivedSpec, DeriveStep, DropStep, LookupStep, RenameStep, SelectStep


RFEA_SOURCE_TO_ENGLISH: dict[str, str] = {
    "ATLETA": "athlete_name",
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
            DeriveStep(
                [
                    DerivedSpec("rfea_athlete_id", "athlete_id"),
                    DerivedSpec("event_key", "event"),
                    DerivedSpec("event_name", "coalesce(event_name, event_label)"),
                    DerivedSpec("style_code", "style"),
                    DerivedSpec("style_name", "style_label"),
                    DerivedSpec(
                        "main_category",
                        """
                        case
                            when style = 'PC' then 'short_track'
                            when style = 'AL' then 'pista'
                            when style = 'RT' then 'ruta'
                            when style = 'MA' then 'marcha'
                            else null
                        end
                        """,
                    ),
                    DerivedSpec("category_name", "category_label"),
                    DerivedSpec("master_category", "master"),
                    DerivedSpec("gender_key", "gender"),
                    DerivedSpec("gender_name", "gender_label"),
                    DerivedSpec("sector_key", "type"),
                    DerivedSpec("sector_name", "type_label"),
                ]
            ),
            CastStep(
                [
                    CastSpec("page_number", "int"),
                    CastSpec("position", "int"),
                    CastSpec("event_date", "date"),
                    CastSpec("birth_date", "date"),
                ]
            ),
            DropStep(["athlete_id"]),
            LookupStep(
                target="silver.athletes",
                left_on="athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
                drop_left=False,
            ),
            SelectStep(
                [
                    "rfea_athlete_id",
                    "athlete_id",
                    "athlete_name",
                    "event_key",
                    "event_name",
                    "event_variant",
                    "season",
                    "style_code",
                    "style_name",
                    "main_category",
                    "category_key",
                    "category_name",
                    "master_category",
                    "gender_key",
                    "gender_name",
                    "sector_key",
                    "sector_name",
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
