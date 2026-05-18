def test_deployment_env_defaults(monkeypatch):
    monkeypatch.delenv("ATHLETICS_ENV", raising=False)
    monkeypatch.delenv("ATHLETICS_WORK_POOL", raising=False)
    monkeypatch.delenv("ATHLETICS_EXPORT_PROFILE", raising=False)

    from src.orchestration.core import runtime

    assert runtime.deployment_env() == "local"
    assert runtime.work_pool_name() == "athletics-local"
    assert runtime.deployment_export_profile() == "real"


def test_deployment_env_overrides(monkeypatch):
    monkeypatch.setenv("ATHLETICS_ENV", "pro")
    monkeypatch.setenv("ATHLETICS_WORK_POOL", "athletics-pro")
    monkeypatch.setenv("ATHLETICS_EXPORT_PROFILE", "real")

    from src.orchestration.core import runtime

    assert runtime.deployment_env() == "pro"
    assert runtime.work_pool_name() == "athletics-pro"
    assert runtime.deployment_export_profile() == "real"


def test_publish_markdown_artifact_noops_without_prefect(monkeypatch):
    from src.orchestration.core import runtime

    monkeypatch.setattr(runtime, "PREFECT_AVAILABLE", False)

    assert runtime.publish_markdown_artifact("key", "body") is None
