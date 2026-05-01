"""Tests for ADR_STEPS structure invariants."""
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
