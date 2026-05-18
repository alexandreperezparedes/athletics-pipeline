"""Unit tests for BaseFlow ABC and supporting classes."""
import argparse

import pytest


class TestImmediateFuture:
    def test_result_returns_value(self):
        from src.orchestration.core.base_flow import _ImmediateFuture
        future = _ImmediateFuture(42)
        assert future.result() == 42

    def test_result_returns_none(self):
        from src.orchestration.core.base_flow import _ImmediateFuture
        assert _ImmediateFuture(None).result() is None

    def test_result_returns_list(self):
        from src.orchestration.core.base_flow import _ImmediateFuture
        assert _ImmediateFuture([1, 2]).result() == [1, 2]


class TestTaskWrapper:
    def test_call_executes_function(self):
        from src.orchestration.core.base_flow import TaskWrapper
        wrapper = TaskWrapper(lambda x: x * 2, is_prefect=False)
        assert wrapper(5) == 10

    def test_call_passes_kwargs(self):
        from src.orchestration.core.base_flow import TaskWrapper
        wrapper = TaskWrapper(lambda a, b=0: a + b, is_prefect=False)
        assert wrapper(3, b=4) == 7

    def test_submit_without_prefect_returns_immediate_future(self):
        from src.orchestration.core.base_flow import TaskWrapper, _ImmediateFuture
        wrapper = TaskWrapper(lambda x: x + 1, is_prefect=False)
        future = wrapper.submit(3)
        assert isinstance(future, _ImmediateFuture)
        assert future.result() == 4

    def test_submit_future_result_matches_call(self):
        from src.orchestration.core.base_flow import TaskWrapper
        fn = lambda a, b: a * b
        wrapper = TaskWrapper(fn, is_prefect=False)
        assert wrapper.submit(3, 7).result() == wrapper(3, 7)


class TestBaseFlow:
    @pytest.fixture
    def concrete_flow(self):
        from src.orchestration.core.base_flow import BaseFlow

        class EchoFlow(BaseFlow):
            name = "echo"
            help = "test flow"

            def run(self, value=None):
                EchoFlow.last_call = value

            def add_subparser(self, sub):
                p = sub.add_parser("echo", help=self.help)
                p.add_argument("--value", default=None)
                p.set_defaults(func=self._run_from_args)

            def _run_from_args(self, args):
                self.run(value=args.value)
                return 0

        EchoFlow.last_call = None
        return EchoFlow()

    def test_flow_is_callable(self):
        from src.orchestration.core.base_flow import BaseFlow

        class EchoFlow(BaseFlow):
            name = "echo"
            last_call = None

            def run(self, value=None):
                EchoFlow.last_call = value

            def add_subparser(self, sub):
                pass

        flow = EchoFlow()
        flow(value="world")
        assert EchoFlow.last_call == "world"

    def test_make_task_returns_task_wrapper(self, concrete_flow):
        from src.orchestration.core.base_flow import TaskWrapper
        task = concrete_flow.make_task(lambda: None)
        assert isinstance(task, TaskWrapper)

    def test_make_task_executes_correctly(self, concrete_flow):
        def _private_fn():
            return 99

        task = concrete_flow.make_task(_private_fn)
        assert task() == 99

    def test_make_task_explicit_name_accepted(self, concrete_flow):
        calls = []

        def fn():
            calls.append(1)

        task = concrete_flow.make_task(fn, task_name="custom_name")
        task()
        assert calls == [1]

    def test_make_task_submit_works(self, concrete_flow):
        task = concrete_flow.make_task(lambda x: x + 10, task_name="adder")
        result = task.submit(5).result()
        assert result == 15

    def test_add_subparser_registers_cmd(self, concrete_flow):
        parser = argparse.ArgumentParser()
        sub = parser.add_subparsers(dest="cmd")
        concrete_flow.add_subparser(sub)
        args = parser.parse_args(["echo", "--value", "test"])
        assert args.value == "test"

    def test_run_from_args_dispatches(self, concrete_flow):
        parser = argparse.ArgumentParser()
        sub = parser.add_subparsers(dest="cmd")
        concrete_flow.add_subparser(sub)
        args = parser.parse_args(["echo", "--value", "dispatched"])
        rc = args.func(args)
        assert rc == 0

    def test_all_layers_constant(self):
        from src.orchestration.core.base_flow import ALL_LAYERS
        assert set(ALL_LAYERS) == {"bronze", "silver", "gold"}
        assert len(ALL_LAYERS) == 3


class TestDependantCascade:
    """Tests for layer-precise dependency cascade."""

    def test_dependant_runs_when_triggered_layer_executed(self):
        """When upstream runs the trigger layer, dependant runs the declared layers."""
        from src.orchestration.core.base_flow import BaseFlow, Dependant

        invocations: list = []

        class Downstream(BaseFlow):
            name = "downstream"

            def run(self, layers=None, **kwargs):
                invocations.append(("downstream", tuple(layers or ()), kwargs))
                return {"layers": list(layers or [])}

            def add_subparser(self, sub):
                pass

        class Upstream(BaseFlow):
            name = "upstream"
            dependants = [Dependant(lambda: Downstream(), "silver", ["gold"])]

            def run(self, layers=None, **kwargs):
                invocations.append(("upstream", tuple(layers or ())))
                return {"layers": list(layers or [])}

            def add_subparser(self, sub):
                pass

        upstream = Upstream()
        upstream.run(layers=["silver"])
        upstream._cascade(["silver"])
        assert ("upstream", ("silver",)) in invocations
        assert ("downstream", ("gold",), {"dependencies": False}) in invocations

    def test_dependant_does_not_run_when_trigger_layer_not_executed(self):
        from src.orchestration.core.base_flow import BaseFlow, Dependant

        invocations: list = []

        class Downstream(BaseFlow):
            name = "downstream2"

            def run(self, layers=None, **kwargs):
                invocations.append("downstream2")

            def add_subparser(self, sub):
                pass

        class Upstream(BaseFlow):
            name = "upstream2"
            dependants = [Dependant(lambda: Downstream(), "silver", ["gold"])]

            def run(self, layers=None, **kwargs):
                pass

            def add_subparser(self, sub):
                pass

        Upstream()(layers=["bronze"])
        assert "downstream2" not in invocations

    def test_no_cascade_when_dependants_empty(self):
        from src.orchestration.core.base_flow import BaseFlow

        invocations: list = []

        class Solo(BaseFlow):
            name = "solo"

            def run(self, layers=None, **kwargs):
                invocations.append("solo")

            def add_subparser(self, sub):
                pass

        Solo()(layers=["silver"])
        assert invocations == ["solo"]
