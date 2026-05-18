"""Tests for ADR_STEPS structure invariants."""
import re

from src.orchestration.ddl.tables import SILVER_TABLES
from src.orchestration.flows.adr.queries import ADR_STEPS
from src.etl.steps import SelectStep, ExplodeStep


def test_encoder_sessions_silver_select_columns_match_explode():
    """SelectStep must reference columns produced upstream — no phantoms."""
    silver_steps = ADR_STEPS["encoder_sessions"]["silver"]

    explode_step = next(s for s in silver_steps if isinstance(s, ExplodeStep))
    explode_outputs = {col.name for col in explode_step._columns}
    explode_outputs |= {"session_id", "session_name", "test_date", "_athlete_name"}

    select_step = next(s for s in silver_steps if isinstance(s, SelectStep))
    select_inputs = set(select_step._columns)

    missing = select_inputs - explode_outputs
    assert not missing, f"SelectStep references columns not produced upstream: {missing}"


def test_velocity_profiles_silver_selects_ddl_columns_before_updated_at():
    """Velocity profiles silver must not leak raw Bronze columns into Delta writes."""
    silver_steps = ADR_STEPS["velocity_profiles"]["silver"]

    select_step = silver_steps[-1]

    assert isinstance(select_step, SelectStep)
    ddl_columns = re.findall(
        r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s+", SILVER_TABLES["silver.adr_velocity_profiles"], re.M
    )
    expected_columns = [column for column in ddl_columns if column != "_updated_at"]
    assert select_step._columns == expected_columns
