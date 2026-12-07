"""Run dbt from Python: the "T" of ELT, called by the DAG after the load.

dbt is installed in its own virtual environment in the Airflow image (see
the Dockerfile), so it is run as a command, `dbt build`, not imported. This
module builds that command, runs it, copies dbt's output into the task log
line by line, and turns a non-zero exit code into an exception, which is
what makes the Airflow task fail.

    run_dbt_build()        # dbt build --project-dir ... --profiles-dir ...

Why `dbt build` and not `dbt run` then `dbt test`: build walks the model
graph in order and tests each node right after building it. A failing test
on the raw source, or on a staging model, makes dbt *skip* everything
downstream of it, so bad data stops at the first layer that notices it
instead of being written into the marts and tested afterwards.
"""

from __future__ import annotations

import logging
import os
import subprocess
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from weather_elt.config import REPO_ROOT

log = logging.getLogger(__name__)

# Same folders the containers use (DBT_PROJECT_DIR / DBT_PROFILES_DIR in
# docker-compose.yml); on the laptop both default to <repo>/dbt.
DEFAULT_DBT_DIR = REPO_ROOT / "dbt"


# dbt's exit codes: 1 means it ran, but a model or test failed (the data or
# the SQL is wrong, so running it again gives the same result); 2 means it
# could not run at all (bad profile, warehouse unreachable), which may be
# temporary.
DBT_EXIT_FAILURE = 1


class DbtError(RuntimeError):
    """dbt exited with a non-zero code (a model failed, a test failed, ...)."""

    def __init__(self, message: str, returncode: int | None = None):
        super().__init__(message)
        self.returncode = returncode


def dbt_command(
    subcommand: str = "build",
    extra_args: Sequence[str] = (),
    env: Mapping[str, str] | None = None,
) -> list[str]:
    """The dbt command line, with the project and profiles folders made explicit.

    dbt would also read DBT_PROJECT_DIR / DBT_PROFILES_DIR itself, but
    writing them into the command means the task log shows exactly what ran.
    """
    env = os.environ if env is None else env
    project_dir = env.get("DBT_PROJECT_DIR") or str(DEFAULT_DBT_DIR)
    profiles_dir = env.get("DBT_PROFILES_DIR") or project_dir
    return [
        env.get("DBT_EXECUTABLE") or "dbt",
        subcommand,
        "--project-dir",
        project_dir,
        "--profiles-dir",
        profiles_dir,
        *extra_args,
    ]


def run_dbt(
    args: Sequence[str],
    env: Mapping[str, str] | None = None,
    popen: Callable[..., Any] = subprocess.Popen,
) -> list[str]:
    """Run a dbt command, log its output as it arrives, raise DbtError on failure.

    Returns the output lines (handy for tests). `popen` defaults to
    `subprocess.Popen`; tests pass a fake.
    """
    child_env = dict(os.environ if env is None else env)
    # Plain text in the Airflow log instead of ANSI color codes.
    child_env["DBT_USE_COLORS"] = "false"

    log.info("Running: %s", " ".join(args))
    lines: list[str] = []
    # stderr is merged into stdout so errors appear in the log in the order
    # dbt printed them, next to the model they belong to.
    with popen(
        list(args),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=child_env,
    ) as proc:
        for line in proc.stdout:
            line = line.rstrip("\n")
            lines.append(line)
            log.info("dbt | %s", line)
        returncode = proc.wait()

    if returncode != 0:
        # dbt exits with 1 when a model or test failed and 2 when it could not
        # run at all (bad profile, warehouse unreachable). Either way the task
        # must fail; the reason is in the lines logged above.
        raise DbtError(f"{args[0]} {args[1]} failed with exit code {returncode}", returncode)
    return lines


def run_dbt_build(
    env: Mapping[str, str] | None = None,
    popen: Callable[..., Any] = subprocess.Popen,
) -> list[str]:
    """Transform task: build and test every dbt model, in dependency order."""
    return run_dbt(dbt_command("build", env=env), env=env, popen=popen)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    run_dbt_build()


if __name__ == "__main__":
    main()
