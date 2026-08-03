from typing import Optional

import pytest
import snakemake.common.tests
from snakemake_interface_executor_plugins.settings import ExecutorSettingsBase

from snakemake_executor_plugin_lsf import build_jobname, resolve_env_value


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
                    ""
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
