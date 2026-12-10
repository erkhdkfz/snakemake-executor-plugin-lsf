from snakemake_interface_common.exceptions import WorkflowError
import os
from types import SimpleNamespace
from typing import Optional

import pytest
import snakemake.common.tests
from snakemake_interface_executor_plugins.settings import ExecutorSettingsBase

from snakemake_executor_plugin_lsf import (
    Executor,
    build_jobname,
    collect_bind_dirs,
    config_path_values,
    resolve_apptainer_image,
    validate_apptainer_paths,
    workflow_bind_dirs,
    export_apptainer_bind,
    resolve_env_value,
    wrap_with_apptainer,
)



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


class TestWrapWithApptainer:
    """Unit tests for wrapping the worker command in an Apptainer container.

    The helper assumes an image is configured (the "no image" check lives in
    the caller), so it is always called with a real image here.
    """

    def test_basic_wrap(self):
        cmd = "python -m snakemake --mode remote"
        assert (
            wrap_with_apptainer(cmd, "/img/snakemake.sif")
            == "apptainer exec /img/snakemake.sif bash -c "
            "'python -m snakemake --mode remote'"
        )

    def test_wrap_with_args(self):
        cmd = "python -m snakemake --mode remote"
        assert (
            wrap_with_apptainer(cmd, "/img/snakemake.sif", "--bind /projects")
            == "apptainer exec --bind /projects /img/snakemake.sif bash -c "
            "'python -m snakemake --mode remote'"
        )

    def test_precommand_runs_inside_container(self):
        # A precommand chained with && must be inside the bash -c, not split
        # off onto the host.
        cmd = "source activate env && python -m snakemake"
        wrapped = wrap_with_apptainer(cmd, "/img/snakemake.sif")
        assert wrapped == (
            "apptainer exec /img/snakemake.sif bash -c "
            "'source activate env && python -m snakemake'"
        )
        # the '&&' is inside the single-quoted bash -c argument
        assert wrapped.endswith("&& python -m snakemake'")

    def test_single_quotes_are_escaped(self):
        # A single quote in the command must be escaped for the surrounding
        # single-quoted bash -c argument.
        cmd = "echo 'hi'"
        assert (
            wrap_with_apptainer(cmd, "/img/snakemake.sif")
            == "apptainer exec /img/snakemake.sif bash -c 'echo '\\''hi'\\'''"
        )

    def test_image_path_with_space_is_quoted(self):
        cmd = "python -m snakemake"
        assert (
            wrap_with_apptainer(cmd, "/my images/snakemake.sif")
            == "apptainer exec '/my images/snakemake.sif' bash -c "
            "'python -m snakemake'"
        )

    def test_bind_dirs_set_all_env_vars(self):
        # bind_dirs must be exported for both the Apptainer and SingularityCE
        # runtimes: APPTAINER_BIND / SINGULARITY_BIND (the container this plugin
        # starts) and their APPTAINERENV_ / SINGULARITYENV_ variants (propagated
        # to a nested container).
        cmd = "python -m snakemake"
        wrapped = wrap_with_apptainer(
            cmd, "/img/snakemake.sif", bind_dirs=["/omics", "/projects"]
        )
        assert wrapped == (
            "APPTAINER_BIND=/omics,/projects "
            "APPTAINERENV_APPTAINER_BIND=/omics,/projects "
            "SINGULARITY_BIND=/omics,/projects "
            "SINGULARITYENV_SINGULARITY_BIND=/omics,/projects "
            "apptainer exec /img/snakemake.sif bash -c 'python -m snakemake'"
        )

    def test_bind_dirs_combine_with_apptainer_args(self):
        cmd = "python -m snakemake"
        wrapped = wrap_with_apptainer(
            cmd,
            "/img/snakemake.sif",
            apptainer_args="--nv",
            bind_dirs=["/omics"],
        )
        assert wrapped == (
            "APPTAINER_BIND=/omics APPTAINERENV_APPTAINER_BIND=/omics "
            "SINGULARITY_BIND=/omics SINGULARITYENV_SINGULARITY_BIND=/omics "
            "apptainer exec --nv /img/snakemake.sif "
            "bash -c 'python -m snakemake'"
        )

    def test_empty_bind_dirs_add_no_env(self):
        cmd = "python -m snakemake"
        wrapped = wrap_with_apptainer(cmd, "/img/snakemake.sif", bind_dirs=[])
        assert "APPTAINER_BIND" not in wrapped
        assert wrapped.startswith("apptainer exec ")


class TestCollectBindDirs:
    """Unit tests for deriving container bind directories from job files."""

    def test_empty(self):
        assert collect_bind_dirs([]) == []
        assert collect_bind_dirs(["", None]) == []

    def test_dir_of_existing_files(self, tmp_path):
        d = tmp_path / "data"
        d.mkdir()
        f1 = d / "a.txt"
        f1.write_text("x")
        result = collect_bind_dirs([str(f1)])
        assert result == [str(d.resolve())]

    def test_deduplicates(self, tmp_path):
        d = tmp_path / "data"
        d.mkdir()
        (d / "a.txt").write_text("x")
        (d / "b.txt").write_text("y")
        result = collect_bind_dirs([str(d / "a.txt"), str(d / "b.txt")])
        assert result == [str(d.resolve())]

    def test_nonexistent_output_walks_to_existing_ancestor(self, tmp_path):
        d = tmp_path / "results"
        d.mkdir()
        # output file (and its immediate dir) do not exist yet
        out = d / "sub" / "deeper" / "out.txt"
        result = collect_bind_dirs([str(out)])
        assert result == [str(d.resolve())]

    def test_symlink_target_dir_is_included(self, tmp_path):
        real = tmp_path / "real"
        real.mkdir()
        target = real / "data.txt"
        target.write_text("x")
        linkdir = tmp_path / "links"
        linkdir.mkdir()
        link = linkdir / "data.txt"
        link.symlink_to(target)
        result = collect_bind_dirs([str(link)])
        # both the symlink's directory and the real target's directory
        assert str(linkdir.resolve()) in result
        assert str(real.resolve()) in result


class TestExportApptainerBind:
    """Unit tests for exporting binds when the plugin does NOT wrap the job.

    Covers the case where no --lsf-apptainer-image is set but a rule runs
    itself in an Apptainer container (a `container:` directive).
    """

    def test_no_bind_dirs_unchanged(self):
        cmd = "python -m snakemake"
        assert export_apptainer_bind(cmd, None) == cmd
        assert export_apptainer_bind(cmd, []) == cmd

    def test_exports_all_binds(self):
        cmd = "python -m snakemake"
        assert export_apptainer_bind(cmd, ["/omics", "/projects"]) == (
            "(export APPTAINER_BIND=/omics,/projects; "
            "export APPTAINERENV_APPTAINER_BIND=/omics,/projects; "
            "export SINGULARITY_BIND=/omics,/projects; "
            "export SINGULARITYENV_SINGULARITY_BIND=/omics,/projects; "
            "python -m snakemake)"
        )

    def test_binds_scoped_to_subshell(self):
        # the exports are wrapped in a subshell so they do not leak into the
        # surrounding job shell.
        result = export_apptainer_bind("python -m snakemake", ["/omics"])
        assert result.startswith("(export APPTAINER_BIND=/omics; ")
        assert result.endswith(")")

    def test_export_applies_across_precommand_and(self):
        # the subshell wrapping (not a `VAR=val cmd` prefix) means the binds
        # also apply to the part after a precommand's `&&`.
        result = export_apptainer_bind("act && python -m snakemake", ["/omics"])
        assert result.startswith("(export APPTAINER_BIND=/omics; ")
        assert result.endswith("act && python -m snakemake)")


class TestWorkflowBindDirs:
    """The automount also covers what the workflow itself needs, not only job files."""

    @staticmethod
    def _workflow(tmp_path, config, **extra):
        code = tmp_path / "install" / "workflow"
        code.mkdir(parents=True)
        (code / "Snakefile").write_text("")
        run = tmp_path / "data" / "run" / "r1"
        run.mkdir(parents=True)
        return SimpleNamespace(
            workdir_init=str(run),
            main_snakefile=str(code / "Snakefile"),
            deployment_settings=SimpleNamespace(apptainer_prefix=None),
            config=config,
            **extra,
        )

    def test_snakefile_dir_prefix_configfiles_and_source_cache(self, tmp_path):
        prefix = tmp_path / "install" / "cache" / "apptainer"
        prefix.mkdir(parents=True)
        cfgdir = tmp_path / "data" / "run" / "r1"
        cache = tmp_path / "data" / ".cache" / "snakemake"
        cache.mkdir(parents=True)
        wf = self._workflow(
            tmp_path,
            {},
            configfiles=[str(cfgdir / "config.yaml")],
            source_cache_path=cache / "source-cache",
        )
        wf.deployment_settings.apptainer_prefix = prefix
        real = os.path.realpath
        assert workflow_bind_dirs(wf) == sorted(
            {
                real(tmp_path / "install" / "workflow"),
                real(prefix),
                real(cfgdir),
                real(cache),  # source-cache does not exist yet -> nearest existing ancestor
            }
        )

    def test_config_values_that_are_paths_are_bound(self, tmp_path):
        resources = tmp_path / "data" / "resources" / "ref_genome"
        resources.mkdir(parents=True)
        (resources / "genome.fasta").write_text(">c\nA\n")
        sheet = tmp_path / "data" / "resources" / "sheet.csv"
        sheet.write_text("a\n")
        config = {
            "reference_genome": "../../resources/ref_genome/genome.fasta",
            "sample_sheet": str(sheet),
            "nested": {"list": ["docker://debian:trixie-slim", "not a path"]},
            "threads": 4,
        }
        dirs = workflow_bind_dirs(self._workflow(tmp_path, config))
        real = os.path.realpath
        assert real(resources) in dirs
        assert real(sheet.parent) in dirs

    def test_non_paths_urls_and_root_are_ignored(self, tmp_path):
        wf = self._workflow(tmp_path, {"image": "docker://x/y", "root": "/", "n": 1})
        dirs = workflow_bind_dirs(wf)
        assert "/" not in dirs
        assert list(config_path_values({"image": "docker://x/y", "n": 1}, str(tmp_path))) == []

    def test_missing_optional_attributes_are_tolerated(self, tmp_path):
        wf = SimpleNamespace(
            workdir_init=str(tmp_path), main_snakefile=None, deployment_settings=None
        )
        assert workflow_bind_dirs(wf) == []


class TestApptainerImageResolution:
    def test_explicit_image_wins(self, monkeypatch):
        monkeypatch.setenv("APPTAINER_CONTAINER", "/env.sif")
        assert resolve_apptainer_image("/x.sif", "APPTAINER_CONTAINER") == "/x.sif"

    def test_image_from_named_env_var(self, monkeypatch):
        monkeypatch.setenv("APPTAINER_CONTAINER", "/env.sif")
        assert resolve_apptainer_image(None, "APPTAINER_CONTAINER") == "/env.sif"

    def test_nothing_configured_runs_directly(self):
        assert resolve_apptainer_image(None, None) is None

    def test_env_named_but_unset_raises_specific_error(self, monkeypatch):
        monkeypatch.delenv("APPTAINER_CONTAINER", raising=False)
        with pytest.raises(WorkflowError, match="APPTAINER_CONTAINER"):
            resolve_apptainer_image(None, "APPTAINER_CONTAINER")

    def test_missing_image_file_raises(self, tmp_path):
        with pytest.raises(WorkflowError, match="does not exist"):
            validate_apptainer_paths(str(tmp_path / "no.sif"), None)

    def test_missing_prefix_raises(self, tmp_path):
        image = tmp_path / "a.sif"
        image.write_text("")
        with pytest.raises(WorkflowError, match="prefix"):
            validate_apptainer_paths(str(image), str(tmp_path / "nope"))

    def test_uri_and_valid_paths_pass(self, tmp_path):
        image = tmp_path / "a.sif"
        image.write_text("")
        validate_apptainer_paths("docker://debian", None)
        validate_apptainer_paths(str(image), str(tmp_path))


class TestDagInputBinds:
    def test_inputs_of_all_jobs_are_bound(self, tmp_path):
        lib1 = tmp_path / "data" / "lib1"
        lib2 = tmp_path / "data" / "lib2"
        lib1.mkdir(parents=True)
        lib2.mkdir(parents=True)
        run = tmp_path / "run"
        run.mkdir()
        dag = SimpleNamespace(
            jobs=[
                SimpleNamespace(input=[str(lib1 / "a.fastq.gz")]),
                SimpleNamespace(input=[str(lib2 / "b.fastq.gz")]),
            ]
        )
        wf = SimpleNamespace(
            workdir_init=str(run), main_snakefile=None, deployment_settings=None, dag=dag
        )
        real = os.path.realpath
        assert workflow_bind_dirs(wf) == sorted({real(lib1), real(lib2)})
