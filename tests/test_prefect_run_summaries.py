from src.orchestration.flows.athletes.etl import AthletesFlow


def test_emit_metrics_false_does_not_publish(monkeypatch):
    flow = AthletesFlow()
    published = []

    monkeypatch.setattr(flow, "task_silver", lambda date, bronze_base: None)
    monkeypatch.setattr(
        "src.orchestration.core.runtime.publish_markdown_artifact",
        lambda *args, **kwargs: published.append(kwargs),
    )

    flow.run(layers=["silver"], emit_metrics=False, dependencies=False)

    assert published == []


def test_emit_metrics_true_publishes_layers(monkeypatch):
    flow = AthletesFlow()
    published = []

    monkeypatch.setattr(flow, "task_silver", lambda date, bronze_base: None)
    monkeypatch.setattr(
        "src.orchestration.core.runtime.publish_markdown_artifact",
        lambda *args, **kwargs: published.append(kwargs),
    )

    flow.run(layers=["silver"], emit_metrics=True, dependencies=False)

    assert len(published) == 1
    assert "silver" in published[0]["markdown"]
