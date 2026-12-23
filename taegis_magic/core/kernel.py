"""Temporary Jupyter kernels backed by a notebook's inline dependencies."""

import logging
import os
import shutil
import subprocess
import tempfile
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from taegis_magic.core import dependencies

log = logging.getLogger(__name__)

KERNEL_PACKAGE = "ipykernel"

# Always available in a temporary kernel so `%load_ext taegis_magic` and the SDK
# work even when the notebook does not declare them. A requirement the notebook
# declares itself (including its version pin) takes precedence.
REQUIRED_PACKAGES = ("taegis-magic", "taegis-sdk-python")


def kernel_requirements(declared: list[str]) -> list[str]:
    """Requirements for a temporary kernel: ipykernel, the notebook's own
    declared requirements, and any of ``REQUIRED_PACKAGES`` it does not declare."""
    declared_names = {dependencies.requirement_name(req) for req in declared}
    missing = [
        package
        for package in REQUIRED_PACKAGES
        if dependencies.requirement_name(package) not in declared_names
    ]
    if missing:
        log.info(f"Adding {', '.join(missing)} to the temporary kernel.")
    return [KERNEL_PACKAGE, *declared, *missing]


@contextmanager
def temporary_kernel(
    notebook: str | Path,
    virtual_environment: str | Path | None = None,
    keep: bool = False,
) -> Generator[str]:
    """Create and register a kernel for a single notebook execution.

    A virtual environment is created (under a temporary directory unless
    ``virtual_environment`` is given), the notebook's declared dependencies and
    ``ipykernel`` are installed into it, and a kernelspec pointing at that
    environment is registered. The kernelspec is installed under a temporary
    prefix that is added to ``JUPYTER_PATH`` for the duration of the context, so
    nothing is written to the user's Jupyter directories. The registration and
    the temporary directory are removed on exit.

    Yields the kernel name to pass to papermill.
    """
    document = dependencies.read(notebook) or {}
    requirements = dependencies.validate_dependencies(document)

    tmpdir = Path(tempfile.mkdtemp(prefix="taegis-magic-kernel-"))
    environment = Path(virtual_environment) if virtual_environment else tmpdir / "venv"
    previous_jupyter_path = os.environ.get("JUPYTER_PATH")

    try:
        python = dependencies.ensure_environment(
            environment, document.get("requires-python")
        )
        dependencies.install_requirements(
            environment, kernel_requirements(requirements)
        )

        name = f"taegis-magic-{uuid.uuid4().hex[:8]}"
        prefix = tmpdir / "prefix"
        subprocess.run(
            [
                str(python),
                "-m",
                "ipykernel",
                "install",
                "--prefix",
                str(prefix),
                "--name",
                name,
                "--display-name",
                f"Taegis Magic ({Path(notebook).name})",
            ],
            check=True,
            capture_output=True,
        )

        jupyter_dir = str(prefix / "share" / "jupyter")
        os.environ["JUPYTER_PATH"] = (
            os.pathsep.join([jupyter_dir, previous_jupyter_path])
            if previous_jupyter_path
            else jupyter_dir
        )
        log.info(f"Registered temporary kernel {name} using {python}")

        yield name
    finally:
        if previous_jupyter_path is None:
            os.environ.pop("JUPYTER_PATH", None)
        else:
            os.environ["JUPYTER_PATH"] = previous_jupyter_path

        if keep:
            log.info(f"Keeping temporary kernel files in {tmpdir}")
        else:
            shutil.rmtree(tmpdir, ignore_errors=True)
