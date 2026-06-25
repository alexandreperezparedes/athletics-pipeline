"""Warehouse contract — SQL DDL for every silver and gold Delta table.

This module is the single source of truth for the schema of every table in
the silver and gold databases. The DDL package reads these dicts to:
  - Bootstrap empty tables on init (`python -m src.orchestration.ddl`).
  - Diff against the live catalog for schema evolution.

Bronze remains unstructured — files in `data/bronze/<source>/partition=*/`.

Editing rules:
  - Add/remove a column here and then run `--evolution`.
  - For renames/properties and other non-additive operations, add an explicit
    entry to `MANUAL_CHANGES` in `evolution.py`.
  - After a `--reset`, `tables.py` alone is enough to rebuild the catalog;
    `MANUAL_CHANGES` only matters for live databases.
  - Silver tables carry only `_updated_at` as pipeline-meta. No
    `_ingest_timestamp`. Gold tables carry no pipeline-meta.
"""
from __future__ import annotations


SILVER_TABLES: dict[str, str] = {
    "silver.athletes": """
        athlete_id       INT     NOT NULL,
        is_active        BOOLEAN,
        alias            STRING  NOT NULL,
        alias_normalized STRING  NOT NULL,
        alias_source     STRING  NOT NULL,
        _updated_at      TIMESTAMP NOT NULL
    """,
    "silver.sprint_trials": """
        date           TIMESTAMP,
        split_time     DOUBLE,
        finish_time    DOUBLE,
        athlete_name   STRING,
        test_name      STRING,
        start_distance DOUBLE,
        split_distance DOUBLE,
        end_distance   DOUBLE,
        _updated_at    TIMESTAMP NOT NULL
    """,
    "silver.adr_encoder_sessions": """
        session_id      STRING,
        session_name    STRING,
        test_date       TIMESTAMP,
        _athlete_name   STRING,
        global_rep      INT,
        set_rep_label   STRING,
        vm              DOUBLE,
        vmp             DOUBLE,
        vmax            DOUBLE,
        rom             DOUBLE,
        one_rm          DOUBLE,
        power           DOUBLE,
        load            DOUBLE,
        exercise        STRING,
        fatigue         DOUBLE,
        pct_1rm         DOUBLE,
        exercise_id     STRING,
        _updated_at     TIMESTAMP NOT NULL
    """,
    "silver.adr_jumping_sessions": """
        session_id       STRING,
        session_name     STRING,
        test_date        TIMESTAMP,
        _athlete_name    STRING,
        index            INT,
        jump_type        STRING,
        flight_time_ms   DOUBLE,
        height_cm        DOUBLE,
        contact_time_ms  DOUBLE,
        rsi              DOUBLE,
        box_height_cm    DOUBLE,
        load             DOUBLE,
        exercise         STRING,
        exercise_id      STRING,
        _updated_at      TIMESTAMP NOT NULL
    """,
    "silver.adr_progress": """
        _doc_id         STRING,
        _athlete_name   STRING,
        current_1rm     DOUBLE,
        previous_1rm    DOUBLE,
        progression_1rm ARRAY<DOUBLE>,
        progression_1rm_text STRING,
        record_date     TIMESTAMP,
        record_row      STRING,
        _updated_at     TIMESTAMP NOT NULL
    """,
    "silver.adr_velocity_profiles": """
        _doc_id        STRING,
        _athlete_name  STRING,
        a              DOUBLE,
        b              DOUBLE,
        new_a          DOUBLE,
        new_b          DOUBLE,
        r2             DOUBLE,
        ref_velocity   DOUBLE,
        v100rm         DOUBLE,
        test_index     INT,
        load_kg        DOUBLE,
        velocity_ms    DOUBLE,
        pct_1rm        DOUBLE,
        power_w        DOUBLE,
        _updated_at    TIMESTAMP NOT NULL
    """,
    "silver.rfea_ranking": """
        rfea_athlete_id   STRING,
        athlete_name      STRING,
        event_key         STRING,
        event_name        STRING,
        event_variant     STRING,
        season            STRING,
        style_code        STRING,
        style_name        STRING,
        main_category     STRING,
        category_key      STRING,
        category_name     STRING,
        master_category   STRING,
        gender_key        STRING,
        gender_name       STRING,
        sector_key        STRING,
        sector_name       STRING,
        performance_mark  STRING,
        reaction_time     STRING,
        wind              STRING,
        birth_date        DATE,
        country           STRING,
        federation        STRING,
        club              STRING,
        championship      STRING,
        position          INT,
        city              STRING,
        event_date        DATE,
        source_url        STRING,
        page_number       INT,
        filters           STRING,
        fetched_at        TIMESTAMP,
        scope_key         STRING,
        row_hash          STRING,
        _updated_at       TIMESTAMP NOT NULL
    """,
    "silver.rfea_ranking_state": """
        scope_key       STRING,
        last_page       INT,
        last_seen_hash  STRING,
        last_crawled_at TIMESTAMP,
        status          STRING,
        error_count     INT,
        _updated_at     TIMESTAMP NOT NULL
    """,
    "silver.chronojump_sessions": """
        source_session_id INT,
        session_name      STRING,
        place             STRING,
        session_date      DATE,
        comments          STRING,
        _updated_at       TIMESTAMP NOT NULL
    """,
    "silver.chronojump_persons": """
        source_person_id INT,
        _athlete_name    STRING,
        sex              STRING,
        birth_date       DATE,
        description      STRING,
        _updated_at      TIMESTAMP NOT NULL
    """,
    "silver.exercise_mappings": """
        accepted_value STRING,
        is_default     BOOLEAN,
        exercise_id    INT,
        _updated_at    TIMESTAMP NOT NULL
    """,
    "silver.jump_type_mappings": """
        accepted_value STRING,
        is_default     BOOLEAN,
        jump_type_id   INT,
        _updated_at    TIMESTAMP NOT NULL
    """,
    "silver.chronojump_person_sessions": """
        source_person_session_id INT,
        source_person_id         INT,
        source_session_id        INT,
        height_cm                DOUBLE,
        weight_kg                DOUBLE,
        comments                 STRING,
        _updated_at              TIMESTAMP NOT NULL
    """,
    "silver.chronojump_jump_types": """
        jump_type         STRING,
        start_in          INT,
        weight            INT,
        description       STRING,
        _updated_at       TIMESTAMP NOT NULL
    """,
    "silver.chronojump_reactive_jump_types": """
        jump_type         STRING,
        start_in          INT,
        weight            INT,
        jumps_limited     INT,
        fixed_value       DOUBLE,
        description       STRING,
        _updated_at       TIMESTAMP NOT NULL
    """,
    "silver.chronojump_jumps": """
        source_jump_id    INT,
        source_person_id  INT,
        source_session_id INT,
        jump_type         STRING,
        flight_time       DOUBLE,
        contact_time      DOUBLE,
        fall              DOUBLE,
        weight            DOUBLE,
        description       STRING,
        angle             DOUBLE,
        simulated         INT,
        test_datetime     TIMESTAMP,
        _updated_at       TIMESTAMP NOT NULL
    """,
    "silver.chronojump_reactive_jumps": """
        source_jump_id    INT,
        source_person_id  INT,
        source_session_id INT,
        jump_type         STRING,
        max_flight_time   DOUBLE,
        max_contact_time  DOUBLE,
        fall              DOUBLE,
        weight            DOUBLE,
        description       STRING,
        avg_flight_time   DOUBLE,
        avg_contact_time  DOUBLE,
        flight_times      STRING,
        contact_times     STRING,
        jumps             INT,
        total_time        DOUBLE,
        limited           STRING,
        angle_string      STRING,
        simulated         INT,
        test_datetime     TIMESTAMP,
        _updated_at       TIMESTAMP NOT NULL
    """,
}


GOLD_TABLES: dict[str, str] = {
    "gold.athletes": """
        id            INT     NOT NULL,
        is_active     BOOLEAN,
        name_viz      STRING,
        full_name     STRING,
        name          STRING,
        lastname      STRING,
        gender_short  STRING,
        gender        STRING,
        year          INT,
        profile       STRING
    """,
    "gold.sprint_trials": """
        trial_id        STRING,
        athlete_id      INT,
        date            TIMESTAMP,
        test_name       STRING,
        start_distance  DOUBLE,
        end_distance    DOUBLE,
        checkpoint_count INT
    """,
    "gold.sprint_segments": """
        segment_id                  STRING,
        trial_id                    STRING,
        start_checkpoint_index      INT,
        end_checkpoint_index        INT,
        segment_index               INT,
        start_distance              DOUBLE,
        end_distance                DOUBLE,
        segment_distance            DOUBLE,
        segment_time                DOUBLE,
        segment_type                STRING,
        average_velocity            DOUBLE,
        acceleration_from_rest      DOUBLE,
        velocity_gain_previous      DOUBLE,
        velocity_gain_previous_pct  DOUBLE,
        velocity_gain_prior_average DOUBLE,
        is_adjacent                 BOOLEAN,
        is_full_trial               BOOLEAN
    """,
    "gold.adr_encoder_sessions": """
        session_id     STRING,
        session_name   STRING,
        test_date      TIMESTAMP,
        global_rep     INT,
        set_rep_label  STRING,
        vm             DOUBLE,
        vmp            DOUBLE,
        vmax           DOUBLE,
        rom            DOUBLE,
        one_rm         DOUBLE,
        power          DOUBLE,
        load           DOUBLE,
        fatigue        DOUBLE,
        pct_1rm        DOUBLE,
        exercise_id    INT,
        athlete_id     INT
    """,
    "gold.adr_progress": """
        _doc_id            STRING,
        current_1rm        DOUBLE,
        previous_1rm       DOUBLE,
        progression_1rm    ARRAY<DOUBLE>,
        progression_1rm_text STRING,
        record_date        TIMESTAMP,
        record_row         STRING,
        improvement        DOUBLE,
        progression_points INT,
        first_value        DOUBLE,
        latest_value       DOUBLE,
        athlete_id         INT
    """,
    "gold.adr_velocity_profiles": """
        _doc_id         STRING,
        a               DOUBLE,
        b               DOUBLE,
        new_a           DOUBLE,
        new_b           DOUBLE,
        r2              DOUBLE,
        ref_velocity    DOUBLE,
        v100rm          DOUBLE,
        test_index      INT,
        load_kg         DOUBLE,
        velocity_ms     DOUBLE,
        pct_1rm         DOUBLE,
        power_w         DOUBLE,
        profile_quality STRING,
        est_1rm_kg      DOUBLE,
        athlete_id      INT
    """,
    "gold.exercises": """
        exercise_id  INT,
        name         STRING,
        device_type  STRING,
        description  STRING
    """,
    "gold.rfea_ranking": """
        athlete_id        INT,
        athlete_name      STRING,
        event_name        STRING,
        performance_mark  STRING,
        reaction_time     STRING,
        wind              STRING,
        birth_date        DATE,
        country           STRING,
        federation        STRING,
        club              STRING,
        championship      STRING,
        position          INT,
        city              STRING,
        event_date        DATE
    """,
    "gold.jump_types": """
        jump_type_id     INT,
        name             STRING,
        variant          STRING,
        description      STRING,
        description_long STRING
    """,
    "gold.jump_results": """
        jump_id               STRING,
        athlete_id            INT,
        source_system         STRING,
        source_record_id      STRING,
        session_id            STRING,
        session_name          STRING,
        date                  TIMESTAMP,
        jump_type_id           INT,
        series_jump_number    INT,
        flight_time           DOUBLE,
        contact_time          DOUBLE,
        jump_height_cm        DOUBLE,
        rsi                   DOUBLE,
        body_weight_kg        DOUBLE,
        extra_weight_kg       DOUBLE,
        extra_weight_percent  DOUBLE,
        initial_speed_ms      DOUBLE,
        q_index               DOUBLE,
        dj_index              DOUBLE,
        dynamic_rebound_index DOUBLE,
        stiffness             DOUBLE,
        jump_power_w          DOUBLE,
        jump_power_formula    STRING,
        normalized_power_w_kg DOUBLE,
        box_height_cm         DOUBLE,
        fall_height_cm        DOUBLE,
        series_id             INT,
        series_jump_count     INT,
        series_total_time     DOUBLE,
        series_avg_flight_time DOUBLE,
        series_max_flight_time DOUBLE,
        series_avg_contact_time DOUBLE,
        series_max_contact_time DOUBLE,
        series_reactive_bosco_power_w DOUBLE,
        series_normalized_reactive_bosco_power_w_kg DOUBLE
    """,
}


def all_tables() -> dict[str, str]:
    """Return SILVER_TABLES | GOLD_TABLES merged."""
    return {**SILVER_TABLES, **GOLD_TABLES}


def table_schema(table: str) -> list[tuple[str, str]]:
    """Return ordered Spark column types from a registered table DDL."""
    return [
        (parts[0], parts[1].lower())
        for line in all_tables()[table].splitlines()
        if (parts := line.strip().rstrip(",").split())
    ]
