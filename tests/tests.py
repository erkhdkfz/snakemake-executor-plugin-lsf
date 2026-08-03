from types import SimpleNamespace
from typing import Optional

import pytest
import snakemake.common.tests
from snakemake_interface_executor_plugins.settings import ExecutorSettingsBase

from snakemake_executor_plugin_lsf import Executor, build_jobname, resolve_env_value


class TestWorkflowsBase(snakemake.common.tests.TestWorkflowsLocalStorageBase):
    __test__ = True

    def get_executor(self) -> str:
        return "lsf"

    def get_executor_settings(self) -> Optional[ExecutorSettingsBase]:
        return None


UUID = "12345678-1234-1234-1234-123456789abc"


class TestBuildJobname:
    """Unit tests for the LSF job-name construction (build_jobname)."""

    @pytest.mark.parametrize(
        "log_folder, wildcard_str_job, kwargs, expected",
        [
            # Default behaviour (no prefix/suffix) must be preserved.
            (
                "rule_foo",
                "sample=A,unit=1",
                {},
                f"Snakemake_rule_foo:sample=A,unit=1___{UUID}",
            ),
            (
                "rule_foo",
                "",
                {},
                f"Snakemake_rule_foo___{UUID}",
            ),
            (
                "group_3",
                "",
                {},
                f"Snakemake_group_3___{UUID}",
            ),
            # Prefix / suffix.
            (
                "rule_foo",
                "",
                {"prefix": "myproj_"},
                f"myproj_Snakemake_rule_foo___{UUID}",
            ),
            (
                "rule_foo",
                "",
                {"suffix": "_v2"},
                f"Snakemake_rule_foo___{UUID}_v2",
            ),
            (
                "rule_foo",
                "sample=A",
                {"prefix": "p-", "suffix": "-s"},
                f"p-Snakemake_rule_foo:sample=A___{UUID}-s",
            ),
            # Default part disabled: only the UUID (+ optional prefix/suffix).
            (
                "rule_foo",
                "sample=A",
                {"include_default": False},
                UUID,
            ),
            (
                "rule_foo",
                "sample=A",
                {"prefix": "only_", "include_default": False},
                f"only_{UUID}",
            ),
            (
                "rule_foo",
                "sample=A",
                {"suffix": "_tag", "include_default": False},
                f"{UUID}_tag",
            ),
        ],
    )
    def test_build_jobname(self, log_folder, wildcard_str_job, kwargs, expected):
        assert build_jobname(UUID, log_folder, wildcard_str_job, **kwargs) == expected

    @pytest.mark.parametrize(
        "kwargs",
        [
            {},
            {"include_default": False},
            {"prefix": "p"},
            {"suffix": "s"},
            {"prefix": "p", "suffix": "s", "include_default": False},
        ],
    )
    def test_uuid_always_present(self, kwargs):
        # The UUID must survive every combination of options, because the
        # status queries filter jobs by it.
        assert UUID in build_jobname(UUID, "rule_foo", "sample=A", **kwargs)


class TestResolveEnvValue:
    """Unit tests for resolving a configured env-var name to its value."""

    @pytest.mark.parametrize("name", [None, ""])
    def test_unset_name_returns_empty(self, name, monkeypatch):
        # No env var configured in the settings.
        monkeypatch.setenv("FOO", "bar")
        assert resolve_env_value(name) == ""

    def test_reads_named_variable(self, monkeypatch):
        monkeypatch.setenv("FOO", "bar")
        assert resolve_env_value("FOO") == "bar"

    def test_missing_variable_returns_empty(self, monkeypatch):
        # Configured name points at a variable that is not set.
        monkeypatch.delenv("MISSING", raising=False)
        assert resolve_env_value("MISSING") == ""

    def test_indirection_feeds_build_jobname(self, monkeypatch):
        # End-to-end: config names the env var, its value becomes the prefix.
        monkeypatch.setenv("MY_PREFIX_VAR", "team42_")
        prefix = resolve_env_value("MY_PREFIX_VAR")
        name = build_jobname(UUID, "rule_foo", "", prefix=prefix)
        assert name == f"team42_Snakemake_rule_foo___{UUID}"


class TestGetQueueArg:
    """
    Unit tests for queue selection in Executor.get_queue_arg.

    The method is exercised with a lightweight stand-in for ``self`` and the
    job, so no live LSF cluster is needed. Queue precedence is:
    per-rule 'lsf_queue' resource > env variable named by --lsf-queue-env >
    cluster default queue.
    """

    @staticmethod
    def _make_executor(queue_env=None, default_queue=""):
        fake = SimpleNamespace()
        fake.executor_settings = SimpleNamespace(queue_env=queue_env)
        fake._fallback_queue = None
        fake.get_default_queue = lambda job: default_queue
        return fake

    @staticmethod
    def _make_job(lsf_queue=None):
        resources = {} if lsf_queue is None else {"lsf_queue": lsf_queue}
        return SimpleNamespace(resources=resources)

    def test_resource_wins_over_env_and_default(self, monkeypatch):
        monkeypatch.setenv("Q", "envq")
        ex = self._make_executor(queue_env="Q", default_queue="defq")
        job = self._make_job(lsf_queue="ruleq")
        assert Executor.get_queue_arg(ex, job) == " -q ruleq"

    def test_env_used_when_no_resource(self, monkeypatch):
        monkeypatch.setenv("Q", "envq")
        ex = self._make_executor(queue_env="Q", default_queue="defq")
        job = self._make_job()
        assert Executor.get_queue_arg(ex, job) == " -q envq"

    def test_falls_back_to_default_queue(self):
        ex = self._make_executor(queue_env=None, default_queue="defq")
        job = self._make_job()
        assert Executor.get_queue_arg(ex, job) == " -q defq"

    def test_no_queue_returns_empty(self):
        ex = self._make_executor(queue_env=None, default_queue="")
        job = self._make_job()
        assert Executor.get_queue_arg(ex, job) == ""

    def test_missing_env_var_falls_back_to_default(self, monkeypatch):
        # queue_env names a variable that is not set -> fall back to default.
        monkeypatch.delenv("Q", raising=False)
        ex = self._make_executor(queue_env="Q", default_queue="defq")
        job = self._make_job()
        assert Executor.get_queue_arg(ex, job) == " -q defq"

    def test_default_not_consulted_when_env_provides_queue(self, monkeypatch):
        # get_default_queue must not run (avoids a spurious warning) when the
        # env variable already provides a queue.
        monkeypatch.setenv("Q", "envq")
        ex = self._make_executor(queue_env="Q")

        def _boom(job):
            raise AssertionError("get_default_queue should not be called")

        ex.get_default_queue = _boom
        job = self._make_job()
        assert Executor.get_queue_arg(ex, job) == " -q envq"

    def test_queue_value_is_shell_quoted(self, monkeypatch):
        # A queue name with a shell metacharacter must be quoted.
        monkeypatch.setenv("Q", "we ird")
        ex = self._make_executor(queue_env="Q")
        job = self._make_job()
        assert Executor.get_queue_arg(ex, job) == " -q 'we ird'"
