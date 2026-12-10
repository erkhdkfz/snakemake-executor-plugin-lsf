__author__ = "Brian Fulton-Howard, David Lähnemann, Johannes Köster, Christian Meesters"
__copyright__ = (
    "Copyright 2023, Brian Fulton-Howard, ",
    "David Lähnemann, ",
    "Johannes Köster, ",
    "Christian Meesters",
)
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"

import math
import os
import re
import shlex
import subprocess
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from typing import List, AsyncGenerator, Optional

import packaging
import snakemake.resources
from humanfriendly import InvalidTimespan, parse_timespan
from snakemake_interface_common.exceptions import WorkflowError
from snakemake_interface_executor_plugins.executors.base import SubmittedJobInfo
from snakemake_interface_executor_plugins.executors.remote import RemoteExecutor
from snakemake_interface_executor_plugins.jobs import JobExecutorInterface
from snakemake_interface_executor_plugins.settings import (
    CommonSettings,
    ExecutorSettingsBase,
)


# Optional:
# Define settings that the user can configure (e.g. via the command line,
# a profile or a workflow's configuration). Snakemake exposes each field as a
# ``--lsf-<field-name>`` command line argument (dashes instead of underscores).
@dataclass
class ExecutorSettings(ExecutorSettingsBase):
    jobname_prefix_env: Optional[str] = field(
        default=None,
        metadata={
            "help": "Name of an environment variable whose value is prepended "
            "to every LSF job name. Note that this is the *name* of the "
            "environment variable to read, not the prefix itself; this lets "
            "the actual value be provided by the runtime environment. Leave "
            "unset for no prefix.",
            "required": False,
        },
    )
    jobname_suffix_env: Optional[str] = field(
        default=None,
        metadata={
            "help": "Name of an environment variable whose value is appended "
            "to every LSF job name. As with the prefix, this is the *name* of "
            "the environment variable to read, not the suffix itself. Leave "
            "unset for no suffix.",
            "required": False,
        },
    )
    jobname_no_default: bool = field(
        default=False,
        metadata={
            "help": "Drop the default 'Snakemake_<rule>:<wildcards>' part of "
            "the job name, keeping only the configured prefix/suffix and the "
            "run UUID.",
            "required": False,
        },
    )
    queue_env: Optional[str] = field(
        default=None,
        metadata={
            "help": "Name of an environment variable whose value is used as the "
            "LSF queue (bsub -q) when a rule does not set the 'lsf_queue' "
            "resource. As with the job-name settings, this is the *name* of the "
            "environment variable to read, not the queue itself. It takes "
            "precedence over the cluster default queue, but not over a rule's "
            "'lsf_queue' resource. Leave unset to use the cluster default.",
            "required": False,
        },
    )
    mem_env: Optional[str] = field(
        default=None,
        metadata={
            "help": "Name of an environment variable whose value is used as an "
            "LSF resource requirement, passed verbatim as the 'bsub -R' "
            "argument (the plugin handles the quoting). As with the other *_env "
            "settings, this is the *name* of the environment variable to read. "
            "The value should be a complete requirement string, e.g. "
            "'rusage[mem=1G]'. When set (and the variable has a value) it is "
            "used for every job, taking precedence over the computed "
            "'mem_mb'/'mem_mb_per_cpu' request. This avoids having to "
            "hand-quote '-R \"rusage[mem=...]\"' via lsf_extra.",
            "required": False,
        },
    )
    apptainer_image: Optional[str] = field(
        default=None,
        metadata={
            "help": "Path to (or URI of) an Apptainer/Singularity image (e.g. a "
            ".sif file) in which each submitted job should run. When set, the "
            "job command is wrapped as `apptainer exec <image> bash -c '<job>'`, "
            "so the whole step (including the spawned Snakemake process) runs "
            "inside the container. Use this when Snakemake is not installed on "
            "the compute nodes but is available in the image. The data/working "
            "directory must be reachable inside the container (see "
            "--lsf-apptainer-args for bind mounts). Leave unset to run jobs "
            "directly on the node.",
            "required": False,
        },
    )
    apptainer_image_env: Optional[str] = field(
        default=None,
        metadata={
            "help": "Name of an environment variable whose value is the path of "
            "the Apptainer image in which each job runs; used when "
            "--lsf-apptainer-image is not set. As with the other '-env' "
            "settings this is the *name* of the variable. Inside an Apptainer "
            "container, Apptainer itself sets APPTAINER_CONTAINER to the path "
            "of the running image, so '--lsf-apptainer-image-env "
            "APPTAINER_CONTAINER' runs the jobs in the very image that runs "
            "Snakemake, without any path in the profile.",
            "required": False,
        },
    )
    apptainer_python: Optional[str] = field(
        default="python3",
        metadata={
            "help": "Name of (or absolute path to) the Python interpreter used "
            "to launch the spawned Snakemake worker *inside* the Apptainer image "
            "(only used when --lsf-apptainer-image is set); Snakemake is invoked "
            "as `<interpreter> -m snakemake ...`. The default 'python3' suits "
            "images where that name maps to a Python that has Snakemake "
            "installed. Override it when the image's 'python3' is not the right "
            "one -- e.g. on RHEL/Rocky 9 the base 'python3' is 3.9, too old for "
            "Snakemake 8+, so if you install Snakemake under python3.11 you must "
            "set this to 'python3.11' (or the absolute path of that "
            "interpreter). The container's Snakemake version should match the "
            "submitting host's, since the host builds the worker command line.",
            "required": False,
        },
    )
    apptainer_args: Optional[str] = field(
        default=None,
        metadata={
            "help": "Extra arguments inserted into the `apptainer exec` call "
            "(only used when --lsf-apptainer-image is set), e.g. bind mounts: "
            "'--bind /projects --bind /scratch'. Apptainer binds $HOME, $PWD "
            "and /tmp by default, so you mainly need this for additional shared "
            "storage paths.",
            "required": False,
        },
    )
    apptainer_automount: bool = field(
        default=False,
        metadata={
            "help": "Automatically bind-mount the directories of each job's "
            "input, output and log files into any Apptainer container the job "
            "runs in, together with what the workflow itself needs: the "
            "directory of the main Snakefile, the Apptainer image prefix, the "
            "config file directories, Snakemake's source cache and the "
            "files/directories that string values of the workflow config refer "
            "to (e.g. a reference genome). This mirrors Nextflow's 'autoMounts' "
            "and is useful when your data lives outside the working directory. "
            "It exports "
            "APPTAINER_BIND / SINGULARITY_BIND (and their APPTAINERENV_ / "
            "SINGULARITYENV_ variants) for the job, so the binds are honored "
            "whether the runtime is Apptainer or SingularityCE and the data is "
            "visible both in a container started via "
            "--lsf-apptainer-image and in a container started by a rule's own "
            "'container:' directive (with --sdm apptainer) even when "
            "--lsf-apptainer-image is not set. Directories are bound at their "
            "original host path; symlinked and not-yet-existing output paths "
            "are resolved to their nearest existing parent directory.",
            "required": False,
        },
    )


# Required:
# Specify common settings shared by various executors.
common_settings = CommonSettings(
    # define whether your executor plugin executes locally
    # or remotely. In virtually all cases, it will be remote execution
    # (cluster, cloud, etc.). Only Snakemake's standard execution
    # plugins (snakemake-executor-plugin-dryrun, snakemake-executor-plugin-local)
    # are expected to specify False here.
    non_local_exec=True,
    # Define whether your executor plugin implies that there is no shared
    # filesystem (True) or not (False).
    # This is e.g. the case for cloud execution.
    implies_no_shared_fs=False,
    job_deploy_sources=False,
    pass_default_storage_provider_args=True,
    pass_default_resources_args=True,
    pass_envvar_declarations_to_cmd=False,
    auto_deploy_default_storage_provider=False,
    # wait a bit until bjobs has job info available
    init_seconds_before_status_checks=20,
    pass_group_args=True,
)


# Required:
# Implementation of your executor
class Executor(RemoteExecutor):
    def __post_init__(self):
        self.run_uuid = str(uuid.uuid4())
        self._fallback_project_arg = None
        self._fallback_queue = None
        self._workflow_bind_dirs = None
        self.apptainer_image = resolve_apptainer_image(
            getattr(self.executor_settings, "apptainer_image", None),
            getattr(self.executor_settings, "apptainer_image_env", None),
        )
        if self.apptainer_image:
            deployment = getattr(self.workflow, "deployment_settings", None)
            validate_apptainer_paths(
                self.apptainer_image,
                getattr(deployment, "apptainer_prefix", None),
            )
        self.lsf_config = self.get_lsf_config()

    def workflow_bind_dirs(self):
        """The workflow-wide bind directories, computed once: they are the same for every job."""
        if self._workflow_bind_dirs is None:
            self._workflow_bind_dirs = workflow_bind_dirs(self.workflow)
        return self._workflow_bind_dirs

    def get_python_executable(self):
        """
        Choose the Python interpreter that runs the spawned Snakemake worker.

        The default (``RemoteExecutor.get_python_executable``) returns
        ``sys.executable`` -- the *submitting host's* interpreter, by absolute
        path -- whenever ``software-deployment`` is part of ``--shared-fs-usage``.
        When the whole step is wrapped in our Apptainer image that path points
        at the host's (venv) Python, which is not a valid interpreter inside the
        container, so the job exits non-zero.

        When ``--lsf-apptainer-image`` is set the worker must instead use the
        container's own interpreter (which is where Snakemake is installed --
        the very reason for using the image). We use ``--lsf-apptainer-python``
        (default ``python3``) and let the container's ``PATH`` resolve it. Note
        that on some distributions (e.g. RHEL/Rocky 9) the base ``python3`` is
        3.9, which is too old for Snakemake 8+, so the setting may need to point
        at a newer interpreter such as ``python3.11``. Without the image we keep
        the upstream behaviour.
        """
        if self.apptainer_image:
            return (
                getattr(self.executor_settings, "apptainer_python", None)
                or "python3"
            )
        return super().get_python_executable()

    def run_job(self, job: JobExecutorInterface):
        # Implement here how to run a job.
        # You can access the job's resources, etc.
        # via the job object.
        # After submitting the job, you have to call
        # self.report_job_submission(job_info).
        # with job_info being of type
        # snakemake_interface_executor_plugins.executors.base.SubmittedJobInfo.

        if job.is_group():
            # use the group name, which is in groupid
            log_folder = f"group_{job.groupid}"
            # get all wildcards of all the jobs in the group and
            # prepend each with job name, as wildcards of same
            # name can contain different values across jobs
            wildcard_dict = {
                f"{j.name}__{k}": v
                for j in job.jobs
                for k, v in j.wildcards_dict.items()
            }
        else:
            log_folder = f"rule_{job.name}"
            wildcard_dict = job.wildcards_dict

        if wildcard_dict:
            wildcard_dict_noslash = {
                k: v.replace("/", "___") for k, v in wildcard_dict.items()
            }
            wildcard_str = "..".join(
                [f"{k}={v}" for k, v in wildcard_dict_noslash.items()]
            )
            wildcard_str_job = ",".join(
                [f"{k}={v}" for k, v in wildcard_dict_noslash.items()]
            )
        else:
            wildcard_str = "unique"
            wildcard_str_job = ""

        settings = self.executor_settings
        jobname = build_jobname(
            self.run_uuid,
            log_folder,
            wildcard_str_job,
            prefix=resolve_env_value(settings.jobname_prefix_env),
            suffix=resolve_env_value(settings.jobname_suffix_env),
            include_default=not settings.jobname_no_default,
        )

        lsf_logfile = os.path.abspath(
            f".snakemake/lsf_logs/{log_folder}/{wildcard_str}/{self.run_uuid}.log"
        )

        os.makedirs(os.path.dirname(lsf_logfile), exist_ok=True)

        # generic part of a submission string:
        # we use a run_uuid in the job-name, to allow `--name`-based
        # filtering in the job status checks
        call = f"bsub -J '{jobname}' -o {lsf_logfile} -e {lsf_logfile} -env all"

        call += self.get_project_arg(job)
        call += self.get_queue_arg(job)

        if job.resources.get("runtime"):
            call += f" -W {self.process_time(job.resources.runtime)}"
        elif job.resources.get("time"):
            call += f" -W {self.process_time(job.resources.time)}"
        elif job.resources.get("walltime"):
            call += f" -W {self.process_time(job.resources.walltime)}"
        elif job.resources.get("time_min"):
            if not type(job.resources.time_min) in [int, float]:
                self.logger.error("time_min must be a number")
            if not job.resources.time_min % 1 == 0:
                self.logger.error("time_min must be a whole number")
            call += f" -W {job.resources.time_min}"
        else:
            self.logger.warning(
                "No wall time information given. This might or might not "
                "work on your cluster. "
                "If not, specify the resource runtime in your rule or as a reasonable "
                "default via --default-resources."
            )

        call += f" -n {self.get_cpus(job)}"
        # if a resource requirement is provided via the configured env var, use
        # it as the '-R' argument verbatim; otherwise use the computed request
        mem_env_value = resolve_env_value(self.executor_settings.mem_env)
        if mem_env_value:
            call += f" -R {shlex.quote(mem_env_value)}"
        else:
            mem_ = self.get_mem(job)
            if mem_:
                call += f" -R rusage[mem={mem_}]"
        call += f" -R span[{self.get_span(job)}]"

        if job.resources.get("lsf_extra", False):
            call += f" {job.resources.get('lsf_extra')}"

        exec_job = self.format_job_exec(job)
        # optionally run the whole step inside an Apptainer container (e.g. when
        # Snakemake is not installed on the compute nodes but is in the image)
        apptainer_image = self.apptainer_image
        bind_dirs = None
        if getattr(self.executor_settings, "apptainer_automount", False):
            # auto-bind the dirs holding this job's input/output/log files
            bind_dirs = sorted(
                set(
                    collect_bind_dirs(
                        list(job.input) + list(job.output) + list(job.log)
                    )
                )
                | set(self.workflow_bind_dirs())
            )
        if apptainer_image:
            # wrap the whole step in our container; bind_dirs go via the env
            exec_job = wrap_with_apptainer(
                exec_job,
                apptainer_image,
                getattr(self.executor_settings, "apptainer_args", None) or "",
                bind_dirs=bind_dirs,
            )
        elif bind_dirs:
            # we do not wrap, but a rule may run itself inside an Apptainer
            # container (a `container:` directive); export the binds so that
            # container can still see the job's data
            exec_job = export_apptainer_bind(exec_job, bind_dirs)

        # ensure that workdir is set correctly
        call += f" -cwd {self.workflow.workdir_init}"
        # and finally the job to execute with all the snakemake parameters
        # TODO do I need an equivalent to --wrap?
        # shlex.quote (rather than wrapping in double quotes) so that quotes, "$" and
        # backslashes inside the job (e.g. `--apptainer-args "--bind a --bind b"` or
        # the `bash -c '...'` apptainer wrapper) reach bsub verbatim.
        call += f" {shlex.quote(exec_job)}"

        self.logger.debug(f"bsub call: {call}")
        try:
            out = subprocess.check_output(
                call, shell=True, text=True, stderr=subprocess.STDOUT
            ).strip()
        except subprocess.CalledProcessError as e:
            raise WorkflowError(
                f"LSF job submission failed. The error message was {e.output}"
            )

        lsf_jobid = re.search(r"Job <(\d+)>", out)[1]
        if not lsf_jobid:
            raise WorkflowError(
                f"Could not extract LSF job ID. The submission message was\n{out}"
            )
        lsf_logfile = lsf_logfile.replace("%J", lsf_jobid)
        self.logger.info(
            f"Job {job.jobid} has been submitted with LSF jobid {lsf_jobid} "
            f"(log: {lsf_logfile})."
        )
        self.report_job_submission(
            SubmittedJobInfo(
                job, external_jobid=lsf_jobid, aux={"lsf_logfile": lsf_logfile}
            )
        )

    async def check_active_jobs(
        self, active_jobs: List[SubmittedJobInfo]
    ) -> AsyncGenerator[SubmittedJobInfo, None]:
        # Check the status of active jobs.

        # You have to iterate over the given list active_jobs.
        # For jobs that have finished successfully, you have to call
        # self.report_job_success(job).
        # For jobs that have errored, you have to call
        # self.report_job_error(job).
        # Jobs that are still running have to be yielded.
        #
        # For queries to the remote middleware, please use
        # self.status_rate_limiter like this:
        #
        # async with self.status_rate_limiter:
        #    # query remote middleware here
        fail_stati = ("EXIT", "USUSP", "PSUSP")
        # Cap sleeping time between querying the status of all active jobs:
        max_sleep_time = 180

        job_query_durations = []

        status_attempts = 6

        active_jobs_ids = {job_info.external_jobid for job_info in active_jobs}
        active_jobs_seen = set()

        self.logger.debug("Checking job status")

        for i in range(status_attempts):
            async with self.status_rate_limiter:
                status_of_jobs, job_query_duration = await self.job_stati_bjobs()
                self.logger.debug(
                    f"Checking job statuses, attempt {i}: "
                    f"status_of_jobs={status_of_jobs}, "
                    f"query_duration={job_query_duration}"
                )
                if status_of_jobs is None or job_query_duration is None:
                    self.logger.debug(
                        f"Could not check status of job {self.run_uuid}. "
                        "See error above."
                    )
                    continue
                job_query_durations.append(job_query_duration)
                self.logger.debug(f"status_of_jobs after bjobs is: {status_of_jobs}")
                # only take jobs that are still active
                active_jobs_ids_with_current_status = (
                    set(status_of_jobs.keys()) & active_jobs_ids
                )
                active_jobs_seen = (
                    active_jobs_seen | active_jobs_ids_with_current_status
                )
                missing_status_ever = active_jobs_ids - active_jobs_seen
                if missing_status_ever and i > 2:
                    (
                        status_of_jobs_lsbevt,
                        job_query_duration,
                    ) = await self.job_stati_lsbevents()
                    job_query_durations.append(job_query_duration)
                    status_of_jobs.update(status_of_jobs_lsbevt)
                    self.logger.debug(
                        f"status_of_jobs after LSB_EVENTS is: {status_of_jobs}"
                    )
                    active_jobs_ids_with_current_status = (
                        set(status_of_jobs.keys()) & active_jobs_ids
                    )
                    active_jobs_seen = (
                        active_jobs_seen | active_jobs_ids_with_current_status
                    )
                missing_status = active_jobs_seen - active_jobs_ids_with_current_status
                missing_status_ever = active_jobs_ids - active_jobs_seen

                self.logger.debug(f"active_jobs_seen are: {active_jobs_seen}")
                if not missing_status and not missing_status_ever:
                    break
            if i >= status_attempts - 1:
                self.logger.warning(
                    f"Unable to get the status of all active_jobs that should be "
                    f"in LSF, even after {status_attempts} attempts.\n"
                    f"The jobs with the following job ids were previously seen "
                    "but are no longer reported by bjobs or in LSB_EVENTS:\n"
                    f"{missing_status}\n"
                    f"Please double-check with your LSF cluster administrator, that "
                    "job accounting is properly set up.\n"
                )

        any_finished = False
        for j in active_jobs:
            if j.external_jobid not in status_of_jobs:
                yield j
                continue
            status = status_of_jobs[j.external_jobid]
            if status == "DONE":
                self.report_job_success(j)
                any_finished = True
                active_jobs_seen.remove(j.external_jobid)
            elif status == "UNKWN":
                # the job probably does not exist anymore, but 'sacct' did not work
                # so we assume it is finished
                self.report_job_success(j)
                any_finished = True
                active_jobs_seen.remove(j.external_jobid)
            elif status in fail_stati:
                msg = (
                    f"LSF-job '{j.external_jobid}' failed, LSF status is: "
                    f"'{status}'"
                )
                self.report_job_error(j, msg=msg, aux_logs=[j.aux["lsf_logfile"]])
                active_jobs_seen.remove(j.external_jobid)
            else:  # still running?
                yield j

        if not any_finished:
            self.next_seconds_between_status_checks = min(
                self.next_seconds_between_status_checks + 10, max_sleep_time
            )
        else:
            self.next_seconds_between_status_checks = None

    def cancel_jobs(self, active_jobs: List[SubmittedJobInfo]):
        # Cancel all active jobs.
        # This method is called when Snakemake is interrupted.
        if active_jobs:
            # TODO chunk jobids in order to avoid too long command lines
            jobids = " ".join([job_info.external_jobid for job_info in active_jobs])
            try:
                # timeout set to 60, because a scheduler cycle usually is
                # about 30 sec, but can be longer in extreme cases.
                # Under 'normal' circumstances, 'bkill' is executed in
                # virtually no time.
                subprocess.check_output(
                    f"bkill {jobids}",
                    text=True,
                    shell=True,
                    timeout=60,
                    stderr=subprocess.PIPE,
                )
            except subprocess.TimeoutExpired:
                self.logger.warning("Unable to cancel jobs within a minute.")

    async def job_stati_bjobs(self):
        """
        Obtain LSF job status of all submitted jobs from bjobs
        """
        uuid = self.run_uuid

        statuses_all = []

        res = query_duration = None

        try:
            running_cmd = f"bjobs -noheader -o 'jobid stat' -aJ '*{uuid}*'"
            time_before_query = time.time()
            running = subprocess.check_output(
                running_cmd, shell=True, text=True, stderr=subprocess.PIPE
            )
            query_duration = time.time() - time_before_query
            self.logger.debug(
                "The job status for running jobs was queried "
                f"with command: {running_cmd}\n"
                f"It took: {query_duration} seconds\n"
                f"The output is:\n'{running}'\n"
            )
            if running:
                statuses_all += [tuple(x.split()) for x in running.strip().split("\n")]
        except subprocess.CalledProcessError as e:
            self.logger.error(
                f"The running job status query failed with command: {running_cmd}\n"
                f"Error message: {e.stderr.strip()}\n"
            )
            pass

        if len(statuses_all) > 0:
            res = {x[0]: x[1] for x in statuses_all}

        return (res, query_duration)

    async def job_stati_lsbevents(self):
        """
        Obtain LSF job status of all submitted jobs from LSB_EVENTS
        """
        uuid = self.run_uuid

        statuses = {
            "0": "NULL",  # State null
            "1": "PEND",  # Job is pending (it has not been dispatched yet).
            "2": "PSUSP",  # Pending job suspended by owner or LSF sysadmin.
            "4": "RUN",  # Job is running.
            "8": "SSUSP",  # Running suspended by the system. *
            "16": "USUSP",  # Running job suspended by owner or LSF sysadmin.
            "32": "EXIT",  # Job terminated with a non-zero status. **
            "64": "DONE",  # Job has terminated with status 0.
            "128": "PDONE",  # Post job process done successfully.
            "256": "PERR",  # Post job process has an error.
            "512": "WAIT",  # Chunk job waiting its turn to exec.
            "32768": "RUNKWN",  # Stat unknown (remote cluster contact lost).
            "65536": "UNKWN",  # Stat unknown (local cluster contact lost). ***
            "131072": "PROV",  # Job is provisional. ****
        }

        #   * because execution host was overloaded or queue run window closed.
        #   ** may have been aborted due to an execution error
        #      or killed by owner or LSF sysadmin.
        #  *** The server batch daemon (sbatchd) on the host on which the job
        #      is processed has lost contact with the master batch daemon
        #      (mbatchd).
        # **** This state shows that the job is dispatched to a standby
        #      power-saved host, and this host is being waken up or started up.

        awk_code = f"""
        awk '
            BEGIN {{
                FPAT = "([^ ]+)|(\\"[^\\"]+\\")"
            }}
            $1 == "\\"JOB_NEW\\"" && $5 == {os.geteuid()} && $42 ~ "{uuid}" {{
                a[$4]
                next
            }}
            $4 in a && $1 == "\\"JOB_STATUS\\"" && $5 != 192 {{
                print $4, $5
            }}
        ' {self.lsf_config['LSB_EVENTS']}
        """

        statuses_all = []

        try:
            time_before_query = time.time()
            finished = subprocess.check_output(
                awk_code, shell=True, text=True, stderr=subprocess.PIPE
            )
            query_duration = time.time() - time_before_query
            self.logger.debug(
                f"The job status for completed jobs was queried.\n"
                f"It took: {query_duration} seconds\n"
                f"The output is:\n'{finished}'\n"
            )
            if finished:
                codes = [tuple(x.split()) for x in finished.strip().split("\n")]
                statuses_all += [(x, statuses[y]) for x, y in codes]
        except subprocess.CalledProcessError as e:
            self.logger.error(
                f"The finished job status query failed with command: {awk_code}\n"
                f"Error message: {e.stderr.strip()}\n"
            )
            pass

        res = {x[0]: x[1] for x in statuses_all}

        return (res, query_duration)

    def get_cpus(self, job: JobExecutorInterface):
        """
        Gets the LSF cpu request amount for the job.
        """
        cpus_total = job.threads
        if job.resources.get("cpus_per_task"):
            cpus_per_task = job.resources.cpus_per_task
            if not isinstance(cpus_per_task, int):
                raise WorkflowError(
                    f"cpus_per_task must be an integer, but is {cpus_per_task}"
                )
            cpus_total = cpus_per_task
        # ensure that at least 1 cpu is requested
        # because 0 is not allowed by LSF
        return max(1, cpus_total)

    def get_mem(self, job: JobExecutorInterface):
        """
        Gets the LSF memory request amount for the job.
        Handles the request regardless of whether memory
        is allocated per job or per cpu.
        """
        conv_fcts = {"K": 1024, "M": 1, "G": 1 / 1024, "T": 1 / (1024**2)}
        mem_unit = self.lsf_config.get("LSF_UNIT_FOR_LIMITS", "MB")
        conv_fct = conv_fcts[mem_unit[0]]
        cpus_total = self.get_cpus(job)
        if job.resources.get("mem_mb_per_cpu"):
            mem_ = job.resources.mem_mb_per_cpu * conv_fct
        elif job.resources.get("mem_mb"):
            mem_ = job.resources.mem_mb * conv_fct / cpus_total
        else:
            self.logger.warning(
                "No job memory information ('mem_mb' or 'mem_mb_per_cpu') is given "
                "- submitting without. This might or might not work on your cluster."
            )
            mem_ = None
        if self.lsf_config["LSF_MEMFMT"] == "perjob":
            mem_ *= cpus_total
        return mem_

    def get_span(self, job: JobExecutorInterface):
        """
        Gets the LSF span string for the job
        """
        # MPI job
        if job.resources.get("mpi", False):
            if job.resources.get("span", False):
                span = job.resources.get("span")
            elif job.resources.get("ptile", False):
                span = f"ptile={job.resources.get('ptile')}"
            elif job.resources.get("cpus_per_node", False):
                span = f"ptile={job.resources.get('cpus_per_node')}"

            # validate that span is a valid LSF span
            # https://www.ibm.com/docs/en/spectrum-lsf/10.1.0?topic=strings-span-string
            # There is no support here for the 'tasks' because LSF only has a concept of
            # total cores and not the Slurm tasks.
            # We have implemented cpus_per_node to use ptile for cores per host.
            valid_span = r"^ptile=(('!'|\w+:\d+|\d+),?)+|hosts=\d+|stripe(=\d+)?$"
            if not re.match(valid_span, span):
                raise WorkflowError(f"Invalid span: {span}")
        else:
            span = "hosts=1"
        return span

    def get_project_arg(self, job: JobExecutorInterface):
        """
        checks whether the desired project is valid,
        returns a default project, if applicable
        else raises an error - implicetly.
        """
        if job.resources.get("lsf_project"):
            # No current way to check if the project is valid
            return f" -P {job.resources.lsf_project}"
        else:
            if self._fallback_project_arg is None:
                self.logger.warning("No LSF project given, trying to guess.")
                project = self.get_project()
                if project:
                    self.logger.warning(f"Guessed LSF project: {project}")
                    self._fallback_project_arg = f" -P {project}"
                else:
                    self.logger.warning(
                        "Unable to guess LSF project. Trying to proceed without."
                    )
                    self._fallback_project_arg = ""  # no project specific args for bsub
            return self._fallback_project_arg

    def process_time(self, time) -> str | int:
        """
        Convert a time specification to minutes (integer).

        Supports:
        - Numeric values (assumed to be in minutes): 120, 120.5
        - Snakemake-style time strings: "6d", "12h", "30m", "90s", "2d12h30m"
        - SLURM time formats:
            - "minutes" (e.g., "60")
            - "minutes:seconds" (interpreted as hours:minutes, e.g., "60:30")
            - "hours:minutes:seconds" (e.g., "1:30:45")
            - "days-hours" (e.g., "2-12")
            - "days-hours:minutes" (e.g., "2-12:30")
            - "days-hours:minutes:seconds" (e.g., "2-12:30:45")

        Args:
            time: Time specification as string, int, or float

        Returns:
            Time in minutes as integer (fractional minutes are rounded)
            Initial string if it cannot be parsed as a time specification

        """

        # Return rounded up if numeric
        if isinstance(time, (int, float)):
            return math.ceil(time)

        # otherwise cooerce to string and strip
        time_str = str(time).strip()

        # Try to parse as plain number first
        try:
            return math.ceil(float(time_str))
        except ValueError:
            pass

        # Try to parse as snakemake 9.16.3+ time
        smv = packaging.version.parse(snakemake.__version__)
        minver = packaging.version.parse("9.16.3")
        if smv >= minver:
            try:
                from snakemake.resources import Resource

                return Resource.parse_human_friendly("runtime", time_str)
            except WorkflowError:
                pass
            except ImportError:
                pass

        # Try to parse as humanfriendly time
        try:
            return math.ceil(parse_timespan(time_str) / 60)
        except InvalidTimespan:
            pass

        # Try to parse as Slurm time format or colon-separated format
        slurm = re.compile(r"^(\d+)-(\d+)(?::(\d{2}))?(?::(\d{2}(?:\.\d+)?))?$")
        colon = re.compile(r"^(?:(\d+):)?(\d+):(\d{2}(?:\.\d+)?)$")

        if match := slurm.match(time_str):
            d, h, m, s = (float(x or 0) for x in match.groups())
        elif match := colon.match(time_str):
            h, m, s = (float(x or 0) for x in match.groups())
            d = 0
            if re.match(r"^\d+:\d\d$", time_str):
                self.logger.warning(
                    "Assuming min:sec for compatibility with other "
                    "executors, despite LSF using hours and minutes."
                )
        else:
            self.logger.warning("time is not parsable. Passing as trimmed string.")
            return shlex.quote(time_str)

        return math.ceil(d * 1440 + h * 60 + m + s / 60)

    def get_queue_arg(self, job: JobExecutorInterface):
        """
        Determine the '-q <queue>' argument for a job.

        Queue precedence:
          1. the per-rule 'lsf_queue' resource,
          2. an environment variable named via '--lsf-queue-env',
          3. the cluster default queue.
        Returns an empty string if none of these yields a queue.
        """
        lsf_queue = job.resources.get("lsf_queue")
        env_queue = resolve_env_value(self.executor_settings.queue_env)
        # Only fall back to (and warn about) the cluster default queue when
        # neither the resource nor the configured env variable provides one.
        if lsf_queue or env_queue:
            default_queue = ""
        else:
            if self._fallback_queue is None:
                self._fallback_queue = self.get_default_queue(job)
            default_queue = self._fallback_queue
        # precedence: per-rule resource > env variable > cluster default
        queue = lsf_queue or env_queue or default_queue or ""
        if queue:
            return f" -q {shlex.quote(queue)}"
        else:
            return ""

    def get_project(self):
        """
        tries to deduce the project from recent jobs,
        returns None, if none is found
        """
        cmd = "bhist -l -a | grep Project"
        try:
            bhist_out = subprocess.check_output(
                cmd, shell=True, text=True, stderr=subprocess.PIPE
            )
            projects = re.findall(r"Project <([^<>]+)>", bhist_out)
            counter = Counter(projects)
            return counter.most_common(1)[0][0]
        except subprocess.CalledProcessError as e:
            self.logger.warning(
                f"No project was given, not able to get a LSF project from bhist: "
                f"{e.stderr}"
            )
            return None

    def get_default_queue(self, job):
        """
        if no queue is given, checks whether a fallback onto a default
        queue is possible
        """
        if "DEFAULT_QUEUE" in self.lsf_config:
            return self.lsf_config["DEFAULT_QUEUE"]
        self.logger.warning(
            f"No queue was given for rule '{job}', and unable to find "
            "a default queue."
            " Trying to submit without queue information."
            " You may want to invoke snakemake with --default-resources "
            "'lsf_queue=<your default queue>'."
        )
        return ""

    @staticmethod
    def get_lsf_config():
        lsf_config_raw = subprocess.run(
            "badmin showconf mbd", shell=True, capture_output=True, text=True
        )

        lsf_config_lines = lsf_config_raw.stdout.strip().split("\n")
        lsf_config_tuples = [tuple(x.strip().split(" = ")) for x in lsf_config_lines]
        lsf_config = {x[0]: x[1] for x in lsf_config_tuples[1:]}
        clusters = subprocess.run(
            ["lsclusters", "-w"], shell=True, capture_output=True, text=True
        )
        lsf_config["LSF_CLUSTER"] = clusters.stdout.split("\n")[1].split()[0]
        lsf_config["LSB_EVENTS"] = (
            f"{lsf_config['LSB_SHAREDIR']}/{lsf_config['LSF_CLUSTER']}"
            + "/logdir/lsb.events"
        )
        lsb_params_file = (
            f"{lsf_config['LSF_CONFDIR']}/lsbatch/"
            f"{lsf_config['LSF_CLUSTER']}/configdir/lsb.params"
        )
        with open(lsb_params_file, "r") as file:
            for line in file:
                if "=" in line and not line.strip().startswith("#"):
                    key, value = line.strip().split("=", 1)
                    if key.strip() == "DEFAULT_QUEUE":
                        lsf_config["DEFAULT_QUEUE"] = value.split("#")[0].strip()
                        break

        lsf_config["LSF_MEMFMT"] = os.environ.get(
            "SNAKEMAKE_LSF_MEMFMT", "percpu"
        ).lower()

        return lsf_config


def resolve_apptainer_image(image, image_env):
    """
    Return the Apptainer image to run jobs in: ``image`` if given, else the value of
    the environment variable named ``image_env``, else ``None`` (jobs run directly).

    Raises WorkflowError if ``image_env`` is set but the variable is missing or empty,
    because the profile then asks for an image that cannot be determined.
    """
    if image:
        return image
    if not image_env:
        return None
    value = os.environ.get(image_env, "")
    if not value:
        raise WorkflowError(
            f"--lsf-apptainer-image-env names the environment variable '{image_env}', "
            f"but it is not set or empty. Snakemake does not seem to run inside an "
            f"Apptainer container (which sets APPTAINER_CONTAINER); set "
            f"--lsf-apptainer-image or the variable '{image_env}' instead."
        )
    return value


def validate_apptainer_paths(image, apptainer_prefix):
    """
    Fail early, at plugin start, if a configured local image file or the Apptainer
    image prefix does not exist, instead of letting every job fail after queueing.
    URIs (``docker://...``, ``library://...``) are not checked.
    """
    if image and "://" not in image and not os.path.isfile(image):
        raise WorkflowError(
            f"The Apptainer image for the LSF jobs does not exist or is not a file: '{image}'. "
            f"Check --lsf-apptainer-image / --lsf-apptainer-image-env, and that the path is "
            f"visible in the container that runs Snakemake."
        )
    if apptainer_prefix and not os.path.isdir(os.path.expandvars(str(apptainer_prefix))):
        raise WorkflowError(
            f"The Apptainer image prefix (--apptainer-prefix or $APPTAINER_CACHEDIR) does not "
            f"exist or is not a directory: '{apptainer_prefix}'. It is not mounted in the "
            f"container that runs Snakemake, or the path is wrong."
        )


def resolve_env_value(env_var_name):
    """
    Return the value of the environment variable named ``env_var_name``.

    ``env_var_name`` is itself configured by the user (e.g. via
    ``--lsf-jobname-prefix-env``); this indirection keeps the *name* of the
    environment variable out of the plugin, while letting the actual value be
    supplied by the runtime environment.

    Returns an empty string if ``env_var_name`` is unset (``None``/empty) or if
    the named environment variable does not exist.
    """
    if not env_var_name:
        return ""
    return os.environ.get(env_var_name, "")


# Environment variables used to pass bind mounts to the container runtime.
# Snakemake always shells out to the ``singularity`` command (see
# snakemake/deployment/singularity.py). On systems where that binary is
# Apptainer it reads ``APPTAINER_BIND``; where it is SingularityCE / classic
# Singularity it reads ``SINGULARITY_BIND`` and ignores ``APPTAINER_BIND``. We
# therefore set both families so the binds are honored regardless of which
# runtime is installed. The ``*ENV_*`` prefixed variants inject the same value
# into the container's own environment so a nested container (a rule's
# ``container:`` directive) inherits the binds too.
BIND_ENV_VARS = (
    "APPTAINER_BIND",
    "APPTAINERENV_APPTAINER_BIND",
    "SINGULARITY_BIND",
    "SINGULARITYENV_SINGULARITY_BIND",
)


def collect_bind_dirs(paths):
    """
    Return the sorted, de-duplicated list of existing host directories that must
    be bind-mounted so that the given file ``paths`` (a job's inputs, outputs
    and logs) are visible inside a container.

    For each path both its literal directory and its symlink-resolved directory
    are considered (so a symlinked input and its real target are both mounted).
    Because output paths may not exist yet, each directory is walked up to its
    nearest existing ancestor. Empty entries are ignored.
    """
    dirs = set()
    for p in paths:
        if not p:
            continue
        p = str(p)
        for candidate in (os.path.abspath(p), os.path.realpath(p)):
            d = os.path.dirname(candidate)
            # walk up to the nearest existing directory
            while d and not os.path.isdir(d):
                parent = os.path.dirname(d)
                if parent == d:
                    d = ""
                    break
                d = parent
            if d and os.path.isdir(d):
                dirs.add(d)
    return sorted(dirs)


def nearest_existing_dir(path):
    """Return ``path`` itself if it is a directory, else its nearest existing ancestor ('' if none)."""
    directory = path
    while directory and not os.path.isdir(directory):
        parent = os.path.dirname(directory)
        if parent == directory:
            return ""
        directory = parent
    return directory


def config_path_values(config, workdir):
    """
    Yield the existing filesystem paths (as absolute paths) that string values of a nested
    workflow config refer to. Relative values are resolved against ``workdir``.

    This is the counterpart of Nextflow's autoMounts for values that Snakemake does not see
    as job files, e.g. a reference genome or a sample sheet that the rules only pass on a
    command line.
    """
    stack = [config]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            stack.extend(item.values())
        elif isinstance(item, (list, tuple, set)):
            stack.extend(item)
        elif isinstance(item, (str, os.PathLike)):
            value = os.fspath(item)
            if not value or len(value) > 4096 or "\n" in value or "://" in value:
                continue
            path = value if os.path.isabs(value) else os.path.join(workdir, value)
            if os.path.exists(path):
                yield os.path.abspath(path)


def workflow_bind_dirs(workflow):
    """
    Return the existing host directories that a job's container needs because of the workflow
    itself, beyond the job's own input/output/log files:

    * the directory of the main Snakefile (workflow code, rule files, helper scripts),
    * the Apptainer image prefix,
    * the directories of the config files,
    * Snakemake's source cache,
    * the directories of the files and directories that string values of the config refer to
      (reference genome, sample sheet, ...),
    * the directories of the input files of *all* jobs of the workflow, because a workflow
      may validate or read all of its inputs in every job (e.g. a sample sheet listing all
      samples) and not only the inputs of the job at hand.

    ``/`` is never returned. All attributes beyond ``main_snakefile``, ``workdir_init`` and
    ``deployment_settings`` are optional and read defensively.
    """
    workdir = workflow.workdir_init
    wanted = []  # (path, is_file_like)
    main_snakefile = getattr(workflow, "main_snakefile", None)
    if main_snakefile:
        wanted.append((os.path.dirname(os.path.abspath(str(main_snakefile))), False))
    apptainer_prefix = getattr(
        getattr(workflow, "deployment_settings", None), "apptainer_prefix", None
    )
    if apptainer_prefix:
        wanted.append((os.path.abspath(str(apptainer_prefix)), False))
    for configfile in getattr(workflow, "configfiles", None) or []:
        wanted.append((os.path.dirname(os.path.abspath(str(configfile))), False))
    try:
        wanted.append((os.path.abspath(str(workflow.source_cache_path)), False))
    except Exception:  # not available for every workflow / Snakemake version
        pass
    for path in config_path_values(getattr(workflow, "config", None) or {}, workdir):
        wanted.append((path if os.path.isdir(path) else os.path.dirname(path), False))
    dag = getattr(workflow, "dag", None)
    if dag is not None:
        input_files = [str(f) for job in dag.jobs for f in job.input]
        for directory in collect_bind_dirs(input_files):
            wanted.append((directory, False))

    dirs = set()
    for path, _ in wanted:
        for candidate in (path, os.path.realpath(path)):
            directory = nearest_existing_dir(candidate)
            if directory and directory != os.sep:
                dirs.add(directory)
    return sorted(dirs)


def wrap_with_apptainer(exec_job, image, apptainer_args="", bind_dirs=None):
    """
    Wrap a worker command so it runs inside an Apptainer/Singularity container.

    Assumes an image is configured -- the "no container image" check is the
    caller's responsibility. Returns::

        [APPTAINER_BIND=... APPTAINERENV_APPTAINER_BIND=...] \
            apptainer exec [apptainer_args] <image> bash -c '<exec_job>'

    ``bash -c`` is used so that a precommand chained with ``&&`` (as produced by
    Snakemake's job command formatting) runs entirely inside the container
    rather than having the ``&&`` split it on the host. Single quotes in
    ``exec_job`` are escaped for the surrounding single-quoted ``bash -c``
    argument.

    When ``bind_dirs`` is given, the directories are exported via
    ``APPTAINER_BIND`` / ``SINGULARITY_BIND`` (applied to the container started
    here) and their ``APPTAINERENV_`` / ``SINGULARITYENV_`` variants (propagated
    so a nested container started by a rule's ``container:`` directive inherits
    the same binds). Both variable families are set so the binds are honored
    whether the runtime is Apptainer or SingularityCE. Mounting via the
    environment lets both container layers pick the binds up.

    Note: the result is passed to ``bsub`` as a single ``shlex.quote``-d
    argument, so quotes, ``$`` and backslashes inside ``exec_job`` reach the
    job shell verbatim.
    """
    # escape single quotes for the single-quoted `bash -c '...'` argument
    inner = exec_job.replace("'", "'\\''")
    prefix = f"{apptainer_args} " if apptainer_args else ""
    env_prefix = ""
    if bind_dirs:
        binds = shlex.quote(",".join(bind_dirs))
        env_prefix = "".join(f"{var}={binds} " for var in BIND_ENV_VARS)
    return (
        f"{env_prefix}apptainer exec {prefix}{shlex.quote(image)} " f"bash -c '{inner}'"
    )


def export_apptainer_bind(exec_job, bind_dirs):
    """
    Scope the bind environment variables to a worker command that this plugin
    does *not* wrap in a container.

    This covers the case where no ``--lsf-apptainer-image`` is configured but a
    workflow rule runs itself inside an Apptainer/Singularity container (via a
    ``container:`` directive with ``--sdm apptainer``). Making the binds
    available to the worker means the container that Snakemake launches for that
    rule picks them up (the runtime reads ``APPTAINER_BIND`` / ``SINGULARITY_BIND``
    from the environment) and can see the job's input/output directories, even
    though we wrap nothing ourselves.

    The exports are wrapped in a subshell -- ``(export ...; <exec_job>)`` -- so
    that they are confined to this one job command rather than leaking into the
    surrounding job shell, while still being inherited by the ``singularity``
    subprocess Snakemake spawns. A subshell (rather than a bare ``VAR=val cmd``
    prefix) is used so the binds also apply to the part of the command after a
    precommand's ``&&``.

    Returns ``exec_job`` unchanged when ``bind_dirs`` is empty.
    """
    if not bind_dirs:
        return exec_job
    binds = shlex.quote(",".join(bind_dirs))
    exports = "".join(f"export {var}={binds}; " for var in BIND_ENV_VARS)
    return f"({exports}{exec_job})"


def build_jobname(
    run_uuid,
    log_folder,
    wildcard_str_job="",
    prefix="",
    suffix="",
    include_default=True,
):
    """
    Construct the LSF job name (the ``-J`` value).

    By default the name is
    ``Snakemake_{log_folder}:{wildcard_str_job}___{run_uuid}`` (or without the
    ``:{wildcard_str_job}`` part for jobs that have no wildcards), which keeps
    the historic behaviour.

    The name can be customised through the executor settings (see
    ``ExecutorSettings``), which resolve to the ``prefix``/``suffix``/
    ``include_default`` arguments here:

    - ``prefix``: prepended to the name.
    - ``suffix``: appended to the name.
    - ``include_default``: when ``False``, the default
      ``Snakemake_{log_folder}...`` part is dropped, leaving only the
      (optional) prefix, the run UUID and the (optional) suffix.

    The ``run_uuid`` is *always* part of the name, regardless of the options
    above, because the status queries in ``check_active_jobs`` filter submitted
    jobs by this UUID (``bjobs -aJ '*{run_uuid}*'`` and the ``lsb.events``
    scan). Dropping it would make the plugin unable to track its own jobs.
    """
    if include_default:
        if wildcard_str_job:
            default_part = f"Snakemake_{log_folder}:{wildcard_str_job}"
        else:
            default_part = f"Snakemake_{log_folder}"
        body = f"{default_part}___{run_uuid}"
    else:
        body = run_uuid

    return f"{prefix}{body}{suffix}"


def walltime_lsf_to_generic(w):
    """
    convert old LSF walltime format to new generic format
    """
    s = 0
    if type(w) in [int, float]:
        # convert int minutes to hours minutes and seconds
        return w
    elif type(w) is str:
        if re.match(r"^\d+(ms|[smhdw])$", w):
            return w
        elif re.match(r"^\d+:\d+$", w):
            # convert "HH:MM" to hours and minutes
            h, m = map(float, w.split(":"))
        elif re.match(r"^\d+:\d+:\d+$", w):
            # convert "HH:MM:SS" to hours minutes and seconds
            h, m, s = map(float, w.split(":"))
        elif re.match(r"^\d+:\d+\.\d+$", w):
            # convert "HH:MM.XX" to hours minutes and seconds
            h, m = map(float, w.split(":"))
            s = (m % 1) * 60
            m = round(m)
        elif re.match(r"^\d+\.\d+$", w):
            return math.ceil(w)
        elif re.match(r"^\d+$", w):
            return int(w)
        else:
            raise ValueError(f"Invalid walltime format: {w}")
    h = int(h)
    m = int(m)
    s = int(s)
    return math.ceil((h * 60) + m + (s / 60))


def generalize_lsf(rules, runtime=True, memory="perthread_to_perjob"):
    """
    Convert LSF specific resources to generic resources
    """
    re_mem = re.compile(r"^([0-9.]+)(B|KB|MB|GB|TB|PB|KiB|MiB|GiB|TiB|PiB)$")
    for k in rules._rules.keys():
        res_ = rules._rules[k].rule.resources
        if runtime:
            if "walltime" in res_.keys():
                runtime_ = walltime_lsf_to_generic(res_["walltime"])
                del rules._rules[k].rule.resources["walltime"]
            elif "time_min" in res_.keys():
                runtime_ = walltime_lsf_to_generic(res_["time_min"])
                del rules._rules[k].rule.resources["time_min"]
            elif "runtime" in res_.keys():
                runtime_ = walltime_lsf_to_generic(res_["runtime"])
            else:
                runtime_ = False
            if runtime_:
                rules._rules[k].rule.resources["runtime"] = runtime_
        if memory == "perthread_to_perjob":
            if "mem_mb" in res_.keys():
                mem_ = float(res_["mem_mb"]) * res_["_cores"]
                if mem_ % 1 == 0:
                    rules._rules[k].rule.resources["mem_mb"] = int(mem_)
                else:
                    rules._rules[k].rule.resources["mem_mb"] = mem_
            elif "mem" in res_.keys():
                mem_ = re_mem.match(res_["mem"])
                if mem_:
                    mem = float(mem_[1]) * res_["_cores"]
                else:
                    raise ValueError(
                        f"Invalid memory format: {res_['mem']} in rule {k}"
                    )
                if mem % 1 == 0:
                    mem = int(mem)
                rules._rules[k].rule.resources["mem"] = f"{mem}{mem_[2]}"
        elif memory == "rename_mem_mb_per_cpu":
            if "mem_mb" in res_.keys():
                rules._rules[k].rule.resources["mem_mb_per_cpu"] = res_["mem_mb"]
                del rules._rules[k].rule.resources["mem_mb"]
            elif "mem" in res_.keys():
                raise ValueError(
                    f"Cannot rename resource from 'mem' to 'mem_mb_per_cpu' in rule {k}"
                )
