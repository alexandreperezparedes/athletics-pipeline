from __future__ import annotations

from typing import NamedTuple

import pyspark.sql.functions as sf
from pyspark.sql import DataFrame, SparkSession


class JumpType(NamedTuple):
    jump_type_id: int
    name: str
    variant: str
    description: str
    description_long: str
    accepted_values: list[str]
    is_default: bool = False


JUMP_TYPE_ROWS = [
    JumpType(0, "Unknown", "Standard", "Unknown", "Jump type that has not yet been added to the canonical catalog", [], True),
    JumpType(1, "ABK", "Standard", "ABK", "Standard Abalakov jump", ["abalakov", "abk"]),
    JumpType(2, "ABK", "Loaded", "ABK loaded", "Abalakov jump performed with additional weight", ["abkl"]),
    JumpType(3, "CMJ", "Standard", "CMJ", "Standard countermovement jump", ["cmj"]),
    JumpType(4, "CMJ", "Continuous 15-30-1M", "CMJ continuous 15-30-1M", "Continuous countermovement jump protocol using the Chronojump 15-30-1M definition", ["cmj continuo 15-30-1m"]),
    JumpType(5, "CMJ", "Loaded", "CMJ loaded", "Countermovement jump performed with additional weight", ["cmjl"]),
    JumpType(6, "CMJ", "Left", "CMJ left", "Single-leg countermovement jump using the left leg", ["salto unilateral izquierda", "saltounilateralizquierda", "slcmjleft"]),
    JumpType(7, "CMJ", "Right", "CMJ right", "Single-leg countermovement jump using the right leg", ["salto unilateral derecha", "saltounilateralderecha", "slcmjright"]),
    JumpType(8, "CMJ", "Timed", "CMJ timed", "Countermovement jump series performed for a fixed duration", ["cmj(t)"]),
    JumpType(9, "DJ", "Standard", "DJ", "Standard drop jump", ["drop jump", "dropjump"]),
    JumpType(10, "DJ", "Depth", "DJ depth", "Depth variation of the drop jump", ["depth jump", "depthjump"]),
    JumpType(11, "DJ", "Arms", "DJ arms", "Drop jump performed with arm assistance", ["dja"]),
    JumpType(12, "DJ", "No arms", "DJ no arms", "Drop jump performed without arm assistance", ["djna"]),
    JumpType(13, "Free", "Standard", "Free", "Free jump without a more specific protocol classification", ["salto libre", "saltolibre", "free"]),
    JumpType(14, "RJ", "Standard", "RJ", "Standard reactive or repeated jump", ["saltos repetidos", "saltosrepetidos", "rj"]),
    JumpType(15, "RJ", "Jumps", "RJ jumps", "Reactive jump series defined by a target number of jumps", ["rj(j)"]),
    JumpType(16, "RJ", "Timed", "RJ timed", "Reactive jump series performed for a fixed duration", ["rj(t)"]),
    JumpType(17, "Rocket", "Standard", "Rocket", "Standard Rocket jump", ["rocket"]),
    JumpType(18, "SJ", "Standard", "SJ", "Standard squat jump", ["squat jump", "squatjump", "sj"]),
    JumpType(19, "SJ", "Loaded", "SJ loaded", "Squat jump performed with additional weight", ["sjl"]),
    JumpType(20, "TakeOff", "Standard", "TakeOff", "Standard take-off test", ["takeoff"]),
    JumpType(21, "TakeOff", "Loaded", "TakeOff loaded", "Take-off test performed with additional weight", ["takeoffweight"]),
    JumpType(22, "Triple jump", "Standard", "Triple jump", "Standard triple jump", ["triple jump"]),
]


def jump_types_dataframe(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [row[:5] for row in JUMP_TYPE_ROWS],
        "jump_type_id INT, name STRING, variant STRING, description STRING, description_long STRING",
    )


def jump_type_mapping_dataframe(spark: SparkSession) -> DataFrame:
    rows = [
        (accepted_value, row.is_default, row.jump_type_id)
        for row in JUMP_TYPE_ROWS
        for accepted_value in (row.accepted_values or [None])
    ]
    return spark.createDataFrame(
        rows,
        "accepted_value STRING, is_default BOOLEAN, jump_type_id INT",
    ).withColumn("_updated_at", sf.current_timestamp())
