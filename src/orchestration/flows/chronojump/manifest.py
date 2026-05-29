from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Optional

from ....connectors.sources.sqlite import SQLiteConnector, SQLiteReadSession


MINIMUM_DATABASE_VERSION = Decimal("2.46")


@dataclass(frozen=True)
class EntitySpec:
    source_table: str
    bronze_table: str
    key_column: Optional[str] = None


@dataclass(frozen=True)
class ChronojumpSourceInfo:
    database_version: str
    available_tables: frozenset[str]
    unknown_tables: frozenset[str]
    columns_by_table: dict[str, tuple[str, ...]]


def _bronze_name(source_table: str) -> str:
    chars: list[str] = []
    for char in source_table:
        if char.isupper():
            chars.append("_")
            chars.append(char.lower())
        else:
            chars.append(char)
    return "chronojump_" + "".join(chars).lstrip("_")


_KEYED_TABLES = {
    "person77",
    "personSession77",
    "session",
    "sport",
    "speciallity",
    "country",
    "jump",
    "jumpRj",
    "run",
    "runInterval",
    "reactionTime",
    "pulse",
    "multiChronopic",
    "encoder",
    "encoderConfiguration",
    "encoderExercise",
    "encoder1RM",
    "forceSensor",
    "forceSensorExercise",
    "forceSensorElasticBand",
    "forceRFD",
    "runEncoder",
    "runEncoderExercise",
    "fourPlatforms",
    "wilight",
    "beepTest",
}

_PERSISTED_TABLES = (
    "preferences",
    "person77",
    "personSession77",
    "session",
    "tagSession",
    "sessionTagSession",
    "personSessionNotUpload",
    "sport",
    "speciallity",
    "country",
    "chronopicRegister",
    "news",
    "jump",
    "jumpRj",
    "run",
    "runInterval",
    "pulse",
    "reactionTime",
    "multiChronopic",
    "encoder",
    "encoderConfiguration",
    "encoderSignalCurve",
    "encoderExercise",
    "encoder1RM",
    "executeAuto",
    "trigger",
    "forceSensor",
    "forceSensorExercise",
    "forceSensorElasticBand",
    "forceRFD",
    "runEncoder",
    "runEncoderExercise",
    "fourPlatforms",
    "wilight",
    "beepTest",
    "jumpType",
    "jumpRjType",
    "runType",
    "runIntervalType",
    "pulseType",
    "reactionTimeType",
    "graphLinkTable",
    "lastJumpSimpleTypeParams",
    "lastJumpRjTypeParams",
)

CHRONOJUMP_ENTITIES = {
    table: EntitySpec(
        source_table=table,
        bronze_table=_bronze_name(table),
        key_column="uniqueID" if table in _KEYED_TABLES else None,
    )
    for table in _PERSISTED_TABLES
}


def transient_table(table: str) -> bool:
    return table.startswith("sqlite_") or table in {
        "convertTemp",
        "tempJumpRj",
        "tempRunInterval",
        "tempMultiChronopic",
    } or (
        table.startswith("upload") and table.endswith("Temp")
    )


def validate_source(source: str, *, source_strategy: str) -> ChronojumpSourceInfo:
    with SQLiteConnector().open_session(source, source_strategy=source_strategy) as session:
        return inspect_session(session)


def inspect_session(session: SQLiteReadSession) -> ChronojumpSourceInfo:
    tables = session.table_names()
    if "preferences" not in tables:
        raise ValueError("Chronojump source does not contain preferences table")
    version = session.scalar(
        "SELECT value FROM preferences WHERE name = ?", ("databaseVersion",)
    )
    if version is None:
        raise ValueError("Chronojump preferences.databaseVersion is missing")
    try:
        parsed_version = Decimal(str(version))
    except InvalidOperation as exc:
        raise ValueError(f"Invalid Chronojump database version: {version}") from exc
    if parsed_version < MINIMUM_DATABASE_VERSION:
        raise ValueError(
            f"Chronojump database version {version} is older than supported baseline 2.46"
        )

    available = frozenset(table for table in CHRONOJUMP_ENTITIES if table in tables)
    unknown = frozenset(
        table
        for table in tables
        if table not in CHRONOJUMP_ENTITIES and not transient_table(table)
    )
    columns = {table: tuple(session.columns(table)) for table in available}
    return ChronojumpSourceInfo(str(version), available, unknown, columns)
