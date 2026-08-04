# Snakemake executor plugin: LSF

[LSF](https://www.ibm.com/docs/en/spectrum-lsf/) is common high performance
computing batch system.

## Specifying Project and Queue

LSF clusters can have mandatory resource indicators for
accounting and scheduling, [Project]{.title-ref} and
[Queue]{.title-ref}, respectivily. These resources are usually
omitted from Snakemake workflows in order to keep the workflow
definition independent from the platform. However, it is also possible
to specify them inside of the workflow as resources in the rule
definition (see `snakefiles-resources`{.interpreted-text role="ref"}).

To specify them at the command line, define them as default resources:

``` console
$ snakemake --executor lsf --default-resources lsf_project=<your LSF project> lsf_queue=<your LSF queue>
```

If individual rules require e.g. a different queue, you can override
the default per rule:

``` console
$ snakemake --executor lsf --default-resources lsf_project=<your LSF project> lsf_queue=<your LSF queue> --set-resources <somerule>:lsf_queue=<some other queue>
```

Usually, it is advisable to persist such settings via a
[configuration profile](https://snakemake.readthedocs.io/en/latest/executing/cli.html#profiles), which
can be provided system-wide, per user, and in addition per workflow.

This is an example of the relevant profile settings:

```yaml
jobs: '<max concurrent jobs>'
executor: lsf
default-resources:
  - 'lsf_project=<your LSF project>'
  - 'lsf_queue=<your LSF queue>'
```

## Ordinary SMP jobs

Most jobs will be carried out by programs which are either single core
scripts or threaded programs, hence SMP ([shared memory
programs](https://en.wikipedia.org/wiki/Shared_memory)) in nature. Any
given threads and `mem_mb` requirements will be passed to LSF:

``` python
rule a:
    input: ...
    output: ...
    threads: 8
    resources:
        mem_mb=14000
```

This will give jobs from this rule 14GB of memory and 8 CPU cores. It is
advisable to use resonable default resources, such that you don\'t need
to specify them for every rule. Snakemake already has reasonable
defaults built in, which are automatically activated when using any non-local executor
(hence also with lsf). Use mem_mb_per_cpu to give the standard LSF type memory per CPU

## MPI jobs

Snakemake\'s LSF backend also supports MPI jobs, see
`snakefiles-mpi`{.interpreted-text role="ref"} for details.

``` python
rule calc_pi:
  output:
      "pi.calc",
  log:
      "logs/calc_pi.log",
  threads: 40
  resources:
      tasks=10,
      mpi='mpirun',
  shell:
      "{resources.mpi} -np {resources.tasks} calc-pi-mpi > {output} 2> {log}"
```

``` console
$ snakemake --set-resources calc_pi:mpi="mpiexec" ...
```

## Advanced Resource Specifications

A workflow rule may support a number of
[resource specifications](https://snakemake.readthedocs.io/en/latest/snakefiles/rules.html#resources).
For a LSF cluster, a mapping between Snakemake and LSF needs to be performed.

You can use the following specifications:

| LSF                                | Snakemake        | Description                            |
|------------------------------------|------------------|----------------------------------------|
| `-q`                               | `lsf_queue`      | the queue a rule/job is to use         |
| `--W`                              | `walltime`       | the walltime per job in minutes        |
| `-R "rusage[mem=<memory_amount>]"` | `mem`, `mem_mb`  | memory a cluster node must provide     |
|                                    |                  | (`mem`: string with unit, `mem_mb`: i) |
| `-R "rusage[mem=<memory_amount>]"` | `mem_mb_per_cpu` | memory per reserved CPU                |
| omit `-R span[hosts=1]`            | `mpi`            | Allow splitting across nodes for MPI   |
| `-R span[ptile=<ptile>]`           | `ptile`          | Processors per host. Reqires `mpi`     |
| Other `bsub` arguments             | `lsf_extra`      | Other args to pass to `bsub` (str)     |


Each of these can be part of a rule, e.g.:

``` python
rule:
    input: ...
    output: ...
    resources:
        partition: <partition name>
        walltime: <some number>
```

`walltime` and `runtime` are synonyms.

Please note: as `--mem` and `--mem-per-cpu` are mutually exclusive,
their corresponding resource flags `mem`/`mem_mb` and
`mem_mb_per_cpu` are mutually exclusive, too. You can only reserve
memory a compute node has to provide or the memory required per CPU
(LSF does not make any distintion between real CPU cores and those
provided by hyperthreads). The executor will convert the provided options
based on cluster config.

## Additional custom job configuration

There are various `bsub` options not directly supported via the resource
definitions shown above. You may use the `lsf_extra` resource to specify
additional flags to `bsub`:

``` python
rule myrule:
    input: ...
    output: ...
    resources:
        lsf_extra="-R a100 -gpu num=2"
```

Again, rather use a [profile](https://snakemake.readthedocs.io/en/latest/executing/cli.html#profiles) to specify such resources.

## Clusters that use per-job memory requests instead of per-core

By default, this plugin converts the specified memory request into the per-core request expected by most LSF clusters.
So `threads: 4` and `mem_mb=128` will result in `-R rusage[mem=32]`. If the request should be per-job on your cluster
(i.e. `-R rusage[mem=<mem_mb>]`) then set the environment variable `SNAKEMAKE_LSF_MEMFMT` to `perjob`.

The executor automatically detects the request unit from cluster configuration, so if your cluster does not use MB,
you do not need to do anything.

## Customizing the LSF job name

By default, each submitted job is named
`Snakemake_{rule_or_group}:{wildcards}___{run_uuid}` (the `:{wildcards}`
part is omitted for jobs without wildcards). This is what you see in the
`JOB_NAME` column of `bjobs`.

The name can be customized through the executor settings, which can be given on
the command line or from a [profile](https://snakemake.readthedocs.io/en/latest/executing/cli.html#profiles):

| Setting                       | Effect                                                                                                 |
|-------------------------------|--------------------------------------------------------------------------------------------------------|
| `--lsf-jobname-prefix-env`    | *Name* of an environment variable whose value is prepended to every job name.                          |
| `--lsf-jobname-suffix-env`    | *Name* of an environment variable whose value is appended to every job name.                           |
| `--lsf-jobname-no-default`    | Drop the default `Snakemake_<rule>:<wildcards>` part, keeping only the prefix/suffix and the run UUID.  |

Note that the prefix/suffix settings take the **name of an environment
variable**, not the literal string. This keeps the actual value (which may be
user-, project- or site-specific) out of the workflow configuration and lets it
be supplied by the runtime environment.

For example, with a profile containing:

```yaml
lsf-jobname-prefix-env: "MY_PROJECT"
lsf-jobname-suffix-env: "USER"
```

and `MY_PROJECT=proj42_` exported in your environment, a job is named like
`proj42_Snakemake_rule_align:sample=A___<uuid>alice`.

**Note:** the `<run_uuid>` is always kept, regardless of these settings. The
plugin relies on it to track its own jobs (`bjobs -aJ '*<run_uuid>*'`), so it
cannot be removed.

## Setting the queue from an environment variable

Besides the per-rule `lsf_queue` resource, the queue (`bsub -q`) can also be
resolved from an environment variable, configured via `--lsf-queue-env`:

| Setting             | Effect                                                                           |
|---------------------|----------------------------------------------------------------------------------|
| `--lsf-queue-env`   | *Name* of an environment variable whose value is used as the queue.              |

As with the job-name settings, this is the *name* of the environment variable
to read, not the queue itself. The queue is chosen with the following
precedence:

1. the per-rule `lsf_queue` resource,
2. the environment variable named by `--lsf-queue-env`,
3. the cluster default queue.

For example, with `--lsf-queue-env LSF_QUEUE` and `LSF_QUEUE=gpu` exported, all
rules without an explicit `lsf_queue` resource are submitted with `-q gpu`.

## Setting the memory from an environment variable

The memory (and any other `-R` resource requirement) can likewise come from an
environment variable, configured via `--lsf-mem-env`:

| Setting           | Effect                                                                                       |
|-------------------|----------------------------------------------------------------------------------------------|
| `--lsf-mem-env`   | *Name* of an environment variable whose value is used verbatim as the `bsub -R` argument.    |

The value is a **complete requirement string** (e.g. `rusage[mem=1G]`) and is
passed straight to `bsub -R`, with the plugin handling the quoting. When the
variable is set (and non-empty) it is used for every job, taking precedence over
the computed `mem_mb` / `mem_mb_per_cpu` request; when it is unset, memory works
exactly as before.

This replaces the awkward hand-quoted form you would otherwise need via
`lsf_extra`:

```yaml
# before: fragile triple-nested quoting
lsf_extra: "'-R \"rusage[mem=$LSF_MEM]\"'"

# after: just name the env var
lsf-mem-env: "LSF_MEM"
```

With `LSF_MEM="rusage[mem=1G]"` exported, jobs are submitted with
`-R 'rusage[mem=1G]'`.

## Configuring these settings in a profile `config.yaml`

Rather than passing all of the above on the command line, the recommended way is
to persist them in a [profile](https://snakemake.readthedocs.io/en/latest/executing/cli.html#profiles).
A profile is a directory containing a `config.yaml` file; you then run Snakemake
with `--profile <that directory>` (or `--workflow-profile`, or via the
`SNAKEMAKE_PROFILE` environment variable).

Every executor setting maps to a `config.yaml` key by dropping the leading `--`
(so `--lsf-queue-env` becomes `lsf-queue-env`). A complete example
(`myprofile/config.yaml`):

```yaml
# core execution settings
executor: lsf
jobs: 100                       # max concurrently submitted jobs

# default resources applied to every rule
default-resources:
  - "lsf_project=my_project"
  - "runtime=60"                # minutes

# --- this plugin's settings ---
# read the queue from the $LSF_QUEUE environment variable
lsf-queue-env: "LSF_QUEUE"

# job-name customization (names of env variables to read, not the values)
lsf-jobname-prefix-env: "MY_PROJECT"
lsf-jobname-suffix-env: "USER"
# lsf-jobname-no-default: true  # uncomment to drop the default name part
```

Run it with:

```console
export LSF_QUEUE=gpu
export MY_PROJECT=proj42_
snakemake --profile myprofile
```

With the profile above, a job for `rule align` (wildcard `sample=A`, user
`alice`) is submitted with `-q gpu` and named
`proj42_Snakemake_rule_align:sample=A___<uuid>alice`.

Note that `lsf-queue-env`, `lsf-jobname-prefix-env` and `lsf-jobname-suffix-env`
hold the **names** of environment variables — their values (`gpu`, `proj42_`,
`alice`) come from the environment at run time, keeping site-specific values out
of the committed profile.

## Running each job inside an Apptainer container

If Snakemake is **not** installed on your compute nodes (and cannot be, e.g.
because it must not live on the shared filesystem), you can run every job inside
an Apptainer/Singularity image that contains Snakemake. Point the plugin at a
`.sif` image with `--lsf-apptainer-image`:

| Setting                   | Effect                                                                     |
|---------------------------|----------------------------------------------------------------------------|
| `--lsf-apptainer-image`     | Path/URI of an image (e.g. a `.sif`) in which each job runs.               |
| `--lsf-apptainer-args`      | Extra args for `apptainer exec` (only used with the image), e.g. binds.    |
| `--lsf-apptainer-automount` | Auto-bind the directories of each job's input/output/log files.           |

When an image is set, the submitted command is wrapped as:

```
apptainer exec <apptainer-args> <image> bash -c '<the snakemake job command>'
```

so the whole step — including the spawned `python -m snakemake` worker — runs
inside the container. Because the data lives on a shared filesystem, keep using
the default (shared-FS) behaviour; only the *software* comes from the image.
The shared paths must be visible inside the container: Apptainer binds `$HOME`,
`$PWD` and `/tmp` by default, so use `--lsf-apptainer-args` for anything else.

Example profile (`config.yaml`):

```yaml
executor: lsf
jobs: 100
lsf-apptainer-image: "/shared/images/snakemake.sif"
lsf-apptainer-args: "--bind /projects --bind /scratch"
```

### Data outside the working directory: `--lsf-apptainer-automount`

By default a container only sees `$HOME`, `$PWD` (the workdir) and `/tmp`, so if
your input/output files live at absolute paths **outside** the working directory
they are invisible inside the container and the step fails to find them. You can
list them by hand with `--lsf-apptainer-args "--bind /omics --bind /projects"`,
but `--lsf-apptainer-automount` does it for you: for each job it binds the
directories holding that job's `input`, `output` and `log` files (this mirrors
Nextflow's `autoMounts`).

It works by exporting two environment variables for the job, so the data is
visible in **any** Apptainer container the step runs in:

- `APPTAINER_BIND=<dirs>` — makes the directories visible in the container this
  plugin starts (`--lsf-apptainer-image`) **and** in a container that a rule
  launches itself via a `container:` directive — even when
  `--lsf-apptainer-image` is *not* set.
- `APPTAINERENV_APPTAINER_BIND=<dirs>` — propagates the same binds one level
  deeper, into a container nested inside another (e.g. a rule `container:`
  running inside the `--lsf-apptainer-image` container).

This means you can use `--lsf-apptainer-automount` on its own — without
`--lsf-apptainer-image` — purely to feed the binds to rule-level `container:`
directives (run with `--sdm apptainer`).

Symlinked inputs also get their real target directory bound, and output paths
that don't exist yet are resolved to their nearest existing parent directory.

```yaml
executor: lsf
jobs: 100
lsf-apptainer-image: "/shared/images/snakemake.sif"
lsf-apptainer-automount: true
```

Requirements:

- **Apptainer/Singularity** must be available on the compute nodes (it is on
  most HPC systems).
- The **image** must contain Snakemake (ideally the same version as the head
  node) plus your rules' dependencies and any storage/interface plugins the
  workflow uses.
- This differs from Snakemake's built-in `--software-deployment-method
  apptainer`: that runs the *rule* inside a container from *within* an
  already-running Snakemake, which cannot help when Snakemake is missing on the
  node. This setting wraps the job at submission time instead, so the node only
  needs Apptainer.

