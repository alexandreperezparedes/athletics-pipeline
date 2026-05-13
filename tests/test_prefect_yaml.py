from pathlib import Path

import yaml


def _prefect_yaml():
    return yaml.safe_load(Path("prefect.yaml").read_text(encoding="utf-8"))


def test_prefect_yaml_has_five_deployments():
    data = _prefect_yaml()
    names = {deployment["name"] for deployment in data["deployments"]}

    assert names == {
        "athletes/{{ $ATHLETICS_ENV | default('local') }}",
        "sprint-trials/{{ $ATHLETICS_ENV | default('local') }}",
        "adr/{{ $ATHLETICS_ENV | default('local') }}",
        "rfea-ranking/{{ $ATHLETICS_ENV | default('local') }}",
        "export-sync/{{ $ATHLETICS_ENV | default('local') }}",
    }


def test_prefect_yaml_uses_process_work_pool_env_default():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        assert (
            deployment["work_pool"]["name"]
            == "{{ $ATHLETICS_WORK_POOL | default('athletics-local') }}"
        )


def test_prefect_yaml_schedules_are_paused():
    data = _prefect_yaml()
    for deployment in data["deployments"]:
        assert deployment["schedules"][0]["active"] is False


def test_rfea_schedule_is_weekly():
    data = _prefect_yaml()
    rfea = next(
        deployment
        for deployment in data["deployments"]
        if deployment["entrypoint"].endswith(":rfea_ranking")
    )
    assert rfea["schedules"][0]["cron"] == "0 6 * * 1"
