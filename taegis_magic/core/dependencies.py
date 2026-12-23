"""Inline dependency management for Taegis Magic notebooks.

A notebook declares its dependencies in a code cell tagged ``pyproject``. The
cell holds a PEP 723 style inline metadata block whose content is TOML in the
same shape as the ``[project]`` table of a ``pyproject.toml``::

    # /// notebook
    # requires-python = ">=3.9"
    # dependencies = [
    #     "pandas==2.3.3",
    #     "taegis-magic==2026.6.8",
    # ]
    # ///

The block grammar is the one defined by PEP 723 (https://peps.python.org/pep-0723/).
Blocks are written with the ``notebook`` type; ``script`` blocks are also read so
a block copied from a PEP 723 script works unchanged.
"""

import logging
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import nbformat
import tomli_w

log = logging.getLogger(__name__)

PYPROJECT_TAG = "pyproject"
BLOCK_TYPE = "notebook"
READ_BLOCK_TYPES = (BLOCK_TYPE, "script")

# Reference regular expression from PEP 723.
BLOCK_REGEX = r"(?m)^# /// (?P<type>[a-zA-Z0-9-]+)$\s(?P<content>(^#(| .*)$\s)+)^# ///$"


# ---------------------------------------------------------------------------
# Block parsing and rendering
# ---------------------------------------------------------------------------


def parse_block(source: str) -> dict[str, Any] | None:
    """Parse the inline metadata block from cell source.

    Returns ``None`` when the source has no block. Raises ``ValueError`` when
    there is more than one block or the block is not valid TOML.
    """
    matches = [
        m
        for m in re.finditer(BLOCK_REGEX, source)
        if m.group("type") in READ_BLOCK_TYPES
    ]
    if not matches:
        return None
    if len(matches) > 1:
        raise ValueError(
            f"Multiple {'/'.join(READ_BLOCK_TYPES)} blocks found; only one is allowed"
        )

    content = "".join(
        line[2:] if line.startswith("# ") else line[1:]
        for line in matches[0].group("content").splitlines(keepends=True)
    )
    try:
        return tomllib.loads(content)
    except tomllib.TOMLDecodeError as exc:
        raise ValueError(f"Invalid TOML in notebook metadata block: {exc}") from exc


def render_block(document: dict[str, Any]) -> str:
    """Render a TOML document as a PEP 723 comment block."""
    lines = [f"# /// {BLOCK_TYPE}"]
    for line in tomli_w.dumps(document).splitlines():
        lines.append(f"# {line}" if line else "#")
    lines.append("# ///")
    return "\n".join(lines) + "\n"


def build_document(
    dependencies: list[str] | None = None,
    requires_python: str | None = None,
) -> dict[str, Any]:
    """Build the metadata document for a notebook."""
    if requires_python is None:
        requires_python = f">={sys.version_info.major}.{sys.version_info.minor}"
    return {
        "requires-python": requires_python,
        "dependencies": list(dependencies or []),
    }


def validate_dependencies(document: dict[str, Any]) -> list[str]:
    """Return the dependency list of a document, validating its shape."""
    dependencies = document.get("dependencies", [])
    if not isinstance(dependencies, list) or not all(
        isinstance(dependency, str) for dependency in dependencies
    ):
        raise ValueError("Notebook dependencies must be a list of strings")
    return dependencies


# ---------------------------------------------------------------------------
# Notebook access
# ---------------------------------------------------------------------------


def _is_pyproject_cell(cell: Any) -> bool:
    return cell.cell_type == "code" and PYPROJECT_TAG in cell.metadata.get("tags", [])


def read(notebook: str | Path) -> dict[str, Any] | None:
    """Read the metadata document from a notebook's ``pyproject`` cell.

    Returns ``None`` when the notebook has no such cell or the cell has no block.
    """
    nb = nbformat.read(str(notebook), as_version=4)

    cell = next((c for c in nb.cells if _is_pyproject_cell(c)), None)
    if cell is None:
        log.debug(f'No cell with tag "{PYPROJECT_TAG}" found in {notebook}')
        return None

    document = parse_block(cell.source)
    if document is None:
        log.warning(
            f'No {BLOCK_TYPE} block found in cell tagged "{PYPROJECT_TAG}" in {notebook}'
        )
    return document


def write(notebook: str | Path, document: dict[str, Any]) -> None:
    """Write the metadata document to the notebook's ``pyproject`` cell.

    An existing tagged cell is replaced in place; otherwise a new cell is
    inserted at the top of the notebook.
    """
    source = render_block(document)
    nb = nbformat.read(str(notebook), as_version=4)

    cell = next((c for c in nb.cells if _is_pyproject_cell(c)), None)
    if cell is not None:
        log.info(f"Overwriting existing {PYPROJECT_TAG} cell in {notebook}")
        cell.source = source
    else:
        cell = nbformat.v4.new_code_cell(source=source)
        cell.metadata["tags"] = [PYPROJECT_TAG]
        nb.cells.insert(0, cell)

    nbformat.write(nb, str(notebook))


def add_dependencies(
    notebook: str | Path,
    dependencies: list[str],
    requires_python: str | None = None,
) -> dict[str, Any]:
    """Add dependencies to the notebook's block, creating the cell if needed.

    Existing entries for the same package are replaced.
    """
    document = read(notebook) or build_document(requires_python=requires_python)
    if requires_python:
        document["requires-python"] = requires_python

    current = validate_dependencies(document)
    names = {requirement_name(dep) for dep in dependencies}
    document["dependencies"] = [
        dep for dep in current if requirement_name(dep) not in names
    ] + list(dependencies)

    write(notebook, document)
    return document


def requirement_name(requirement: str) -> str:
    """Normalized package name of a requirement string."""
    match = re.match(r"\s*([A-Za-z0-9][A-Za-z0-9._-]*)", requirement)
    name = match.group(1) if match else requirement
    return re.sub(r"[-_.]+", "-", name).lower()


# ---------------------------------------------------------------------------
# Pinning
# ---------------------------------------------------------------------------


def clean_ansi_format(s: str) -> str:
    """Strip ANSI escape sequences."""
    return re.sub(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])", "", s)


def freeze(python: str | Path | None = None) -> list[str]:
    """Pinned requirements of an environment, as reported by ``uv pip freeze``."""
    command = ["uv", "pip", "freeze", "--exclude-editable"]
    if python:
        command += ["--python", str(python)]
    result = subprocess.run(command, check=True, capture_output=True, encoding="utf-8")
    return [
        line for line in clean_ansi_format(result.stdout).splitlines() if line.strip()
    ]


def pin(
    notebook: str | Path,
    python: str | Path | None = None,
) -> dict[str, Any]:
    """Pin the notebook's declared dependencies to the versions installed.

    Only packages the notebook already declares are pinned (transitive
    dependencies are left to the resolver). Declared packages that are not
    installed are kept as written.
    """
    document = read(notebook)
    if not document:
        raise ValueError("Notebook has no dependency block to pin")

    installed = {requirement_name(req): req for req in freeze(python)}
    pinned = []
    for dependency in validate_dependencies(document):
        name = requirement_name(dependency)
        if name in installed:
            pinned.append(installed[name])
        else:
            log.warning(f"{name} is not installed; leaving '{dependency}' unpinned")
            pinned.append(dependency)

    document["dependencies"] = pinned
    write(notebook, document)
    return document


# ---------------------------------------------------------------------------
# Installation
# ---------------------------------------------------------------------------


def _python_path(environment: Path) -> Path:
    if sys.platform == "win32":
        return environment / "Scripts" / "python.exe"
    return environment / "bin" / "python"


def install_dependencies(
    notebook: str,
    virtual_environment: str,
) -> None:
    """Install dependencies declared in a notebook into a virtual environment.

    The environment is created with ``uv venv`` when its Python interpreter does
    not exist, honoring ``requires-python`` from the block. Dependencies are
    installed with ``uv pip`` so the notebook can be executed using the
    environment's interpreter.
    """
    document = read(notebook)
    if not document:
        return

    dependencies = validate_dependencies(document)
    if not dependencies:
        return

    ensure_environment(Path(virtual_environment), document.get("requires-python"))
    install_requirements(Path(virtual_environment), dependencies)


def ensure_environment(environment: Path, requires_python: str | None = None) -> Path:
    """Create the virtual environment with ``uv venv`` if it does not exist.

    Returns the path of the environment's Python interpreter.
    """
    python_path = _python_path(environment)
    if not python_path.exists():
        command = ["uv", "venv", str(environment)]
        if requires_python:
            command += ["--python", str(requires_python)]
        subprocess.run(command, check=True)
    return python_path


def install_requirements(environment: Path, requirements: list[str]) -> None:
    """Install requirements into an existing virtual environment with ``uv pip``."""
    if not requirements:
        return
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--python",
            str(_python_path(environment)),
            "--upgrade",
            *requirements,
        ],
        check=True,
    )
