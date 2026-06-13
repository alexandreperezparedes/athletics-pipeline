"""RFEA ranking - step definitions per layer."""

from ....etl.steps import (
    CastSpec,
    CastStep,
    DerivedSpec,
    DeriveStep,
    DropStep,
    LookupStep,
    RenameStep,
    SelectStep,
)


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
                    DerivedSpec(
                        "birth_date",
                        "coalesce(to_date(birth_date, 'dd/MM/yyyy'), to_date(birth_date, 'yyyy-MM-dd'))",
                    ),
                    DerivedSpec(
                        "event_date",
                        "coalesce(to_date(event_date, 'dd/MM/yyyy'), to_date(event_date, 'yyyy-MM-dd'))",
                    ),
                    DerivedSpec("rfea_athlete_id", "athlete_id"),
                    DerivedSpec("event_key", "filters_payload.event"),
                    DerivedSpec(
                        "event_name",
                        "coalesce(nullif(event_name, ''), filters_payload.event_label)",
                    ),
                    DerivedSpec("event_variant", "filters_payload.event_variant"),
                    DerivedSpec("season", "filters_payload.season"),
                    DerivedSpec("style_code", "filters_payload.style"),
                    DerivedSpec("style_name", "filters_payload.style_label"),
                    DerivedSpec(
                        "main_category",
                        """
                        case
                            when filters_payload.style = 'PC' then 'short_track'
                            when filters_payload.style = 'AL' then 'pista'
                            when filters_payload.style = 'RT' then 'ruta'
                            when filters_payload.style = 'MA' then 'marcha'
                            else null
                        end
                        """,
                    ),
                    DerivedSpec("category_key", "filters_payload.category_key"),
                    DerivedSpec("category_name", "filters_payload.category_label"),
                    DerivedSpec("master_category", "filters_payload.master"),
                    DerivedSpec("gender_key", "filters_payload.gender"),
                    DerivedSpec("gender_name", "filters_payload.gender_label"),
                    DerivedSpec("sector_key", "filters_payload.type"),
                    DerivedSpec("sector_name", "filters_payload.type_label"),
                ]
            ),
            CastStep(
                [
                    CastSpec("page_number", "int"),
                    CastSpec("position", "int"),
                    CastSpec("fetched_at", "timestamp"),
                ]
            ),
            DropStep(["athlete_id"]),
            SelectStep(
                [
                    "rfea_athlete_id",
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
            LookupStep(
                target="silver.athletes",
                left_on="athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="null",
                drop_left=False,
            ),
            SelectStep(
                [
                    "athlete_id",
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
            ),
        ],
    }
}
