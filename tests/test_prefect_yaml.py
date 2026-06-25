from pathlib import Path

import yaml


def _prefect_yaml():
    return yaml.safe_load(Path("prefect.yaml").read_text(encoding="utf-8"))


def test_prefect_yaml_has_expected_flow_deployments():
    data = _prefect_yaml()
    entrypoints = {deployment["entrypoint"] for deployment in data["deployments"]}

    assert entrypoints == {
        "src.orchestration.prefect_deployments:athletes",
        "src.orchestration.prefect_deployments:sprint_trials",
        "src.orchestration.prefect_deployments:adr",
        "src.orchestration.prefect_deployments:rfea_ranking",
        "src.orchestration.prefect_deployments:chronojump",
        "src.orchestration.prefect_deployments:jumps",
        "src.orchestration.prefect_deployments:adr_jumps",
        "src.orchestration.prefect_deployments:chronojump_jumps",
        "src.orchestration.prefect_deployments:jump_types",
        "src.orchestration.prefect_deployments:exercises",
        "src.orchestration.prefect_deployments:jump_results",
        "src.orchestration.prefect_deployments:export_sync",
        "src.orchestration.prefect_deployments:schema_evolution",
    }


def test_prefect_yaml_uses_local_deployment_name_segment():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        assert deployment["name"].startswith("local")


def test_prefect_yaml_version_is_string():
    data = _prefect_yaml()

    assert isinstance(data["prefect-version"], str)


def test_prefect_yaml_uses_concrete_local_values_for_no_prompt_deploy():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        assert "{{" not in deployment["name"]
        assert deployment["work_pool"]["name"] == "athletics-local"

        for value in deployment.get("parameters", {}).values():
            if isinstance(value, str):
                assert "{{" not in value


def test_prefect_yaml_runs_dependencies_by_default():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        if "dependencies" in deployment["parameters"]:
            assert deployment["parameters"]["dependencies"] is True


def test_prefect_yaml_schedules_are_paused():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        for schedule in deployment.get("schedules", []):
            assert schedule["active"] is False


def test_rfea_schedule_is_weekly():
    data = _prefect_yaml()
    rfea = next(
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":rfea_ranking")
    )
    assert rfea["schedules"][0]["cron"] == "0 6 * * 1"


def test_export_sync_deployment_exposes_refresh_parameter():
    data = _prefect_yaml()
    export_sync = next(
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":export_sync")
    )

    assert export_sync["parameters"]["refresh"] is False


def test_jumps_deployment_exposes_complete_pipeline_parameters():
    data = _prefect_yaml()
    jumps = next(
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":jumps")
    )

    assert set(jumps["parameters"]) == {
        "layers",
        "user",
        "password",
        "mode",
        "source_path",
        "source_strategy",
        "date",
        "export",
        "export_profile",
        "emit_metrics",
        "dependencies",
    }


def test_chronojump_deployments_use_single_editable_incremental_default():
    data = _prefect_yaml()
    chronojump = [
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":chronojump")
    ]

    assert len(chronojump) == 1
    assert chronojump[0]["name"] == "local"
    assert chronojump[0]["parameters"]["mode"] == "incremental"

    chronojump_jumps = next(
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":chronojump_jumps")
    )
    assert chronojump_jumps["parameters"]["mode"] == "incremental"


def test_schema_evolution_deployment_is_manual_and_defaults_to_dry_run():
    data = _prefect_yaml()
    schema_evolution = next(
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":schema_evolution")
    )

    assert schema_evolution["parameters"] == {"dry_run": True}
    assert "schedules" not in schema_evolution
