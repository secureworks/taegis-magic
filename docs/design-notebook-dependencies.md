# Design: Inline Notebook Dependencies and Temporary Kernels

Status: implemented on branch `inline_deps`

## Goal

Make a Jupyter notebook a self-contained unit of work that runs reliably through
`taegis notebook execute` on any platform. The notebook declares what it needs;
Taegis Magic builds an environment from that declaration and runs the notebook in it.

Requirement: the [`uv`](https://docs.astral.sh/uv/) binary on `PATH`.

## Overview

Three pieces:

| Piece | Where | What it does |
|---|---|---|
| Metadata cell | the notebook | A code cell tagged `pyproject` holding a PEP 723 style TOML block |
| Dependency manager | `taegis_magic/core/dependencies.py` | Read, write, pin and install the block's requirements |
| Temporary kernel | `taegis_magic/core/kernel.py` | Build a throwaway venv and kernel for one execution |

The CLI wiring is in `taegis_magic/commands/notebook.py`.

## The metadata cell

The first code cell, tagged `pyproject`:

```python
# /// notebook
# requires-python = ">=3.11"
# dependencies = [
#     "pandas==2.3.3",
#     "taegis-magic==2026.6.8",
# ]
# ///
```

- Block grammar is the reference regex from [PEP 723](https://peps.python.org/pep-0723/);
  the content is TOML shaped like the `[project]` table of a `pyproject.toml`.
- Blocks are **written** with type `notebook`. The PEP defines only `script`, which
  tools such as `uv add --script` act on; they are meant to ignore other types. The reader
  accepts both `notebook` and `script`, so a block pasted from a script works.
- At most one block per cell. More than one, or invalid TOML, raises `ValueError`.
- Only `requires-python` and `dependencies` are used today.

The cell is found by its `pyproject` tag, not by position or content, so it can be moved.

## Components

### `core/dependencies.py`

| Function | Purpose |
|---|---|
| `parse_block(source)` / `render_block(doc)` | Cell source to dict, and back. Round-trips. |
| `read(nb)` / `write(nb, doc)` | Access the tagged cell. `write` replaces it in place, or inserts a new one at index 0. |
| `add_dependencies(nb, reqs, requires_python)` | Merge requirements. A requirement for a package already listed replaces that entry. |
| `pin(nb, python)` | Rewrite declared requirements to the versions currently installed (`uv pip freeze`). |
| `ensure_environment(env, requires_python)` | `uv venv`, only if the interpreter is missing. Returns the interpreter path. |
| `install_requirements(env, reqs)` | `uv pip install --upgrade` into the environment. |
| `install_dependencies(nb, env)` | `read` + `ensure_environment` + `install_requirements`. |
| `requirement_name(req)` | Normalized package name (case and `-`/`_`/`.` insensitive). Used for matching. |

`pin` only pins packages the notebook already declares. Transitive dependencies
are left to the resolver, and a declared package that is not installed is kept
as written with a warning.

### `core/kernel.py`

`temporary_kernel(notebook, virtual_environment=None, keep=False)` is a context
manager that yields a kernel name for papermill.

`kernel_requirements(declared)` returns `ipykernel`, then the notebook's declared
requirements, then any of `taegis-magic` and `taegis-sdk-python` the notebook did
not declare. A declared requirement, including its pin, always wins.

## CLI

```
taegis notebook dependencies add NB "pkg==1.0" ... [--requires-python ">=3.11"]
taegis notebook dependencies pin NB [--virtual-environment DIR]

taegis notebook execute IN [OUT] [--install-dependencies/--no-install-dependencies]
                                 [--temporary-kernel/--no-temporary-kernel]
                                 [--virtual-environment DIR]
```

## Execution flow

`execute` has two mutually exclusive environment modes. `--temporary-kernel` takes
precedence over `--install-dependencies`; `--prepare-only` skips both.

```mermaid
flowchart TD
    A[taegis notebook execute] --> B{prepare-only?}
    B -- yes --> P[papermill prepare only]
    B -- no --> C{temporary-kernel?}
    C -- yes --> K[temporary_kernel context]
    C -- no --> D{install-dependencies?<br/>default on}
    D -- yes --> E["install_dependencies(nb, venv or sys.prefix)"]
    D -- no --> F
    E --> F[papermill.execute_notebook<br/>kernel = --kernel]
    K --> G[papermill.execute_notebook<br/>kernel = temporary kernel]
    G --> H[context exit: cleanup]
    F --> Z[done]
    H --> Z
    P --> Z
```

### Mode 1: install into an existing environment (default)

1. Read the `pyproject` cell. No cell or no dependencies means nothing to do.
2. Target is `--virtual-environment`, else the current interpreter's `sys.prefix`.
3. If the target has no interpreter, `uv venv` creates it (with `--python <requires-python>`).
4. `uv pip install --upgrade <dependencies>` into it.
5. papermill runs with the kernel from `--kernel` or the notebook metadata.

This changes the environment you already have, so it should be used where that
environment is meant to be mutated (CI, containers).

### Mode 2: temporary kernel (`--temporary-kernel`)

```mermaid
sequenceDiagram
    participant CLI as execute
    participant TK as temporary_kernel
    participant UV as uv
    participant IPK as ipykernel
    participant PM as papermill

    CLI->>TK: enter(notebook, --virtual-environment)
    TK->>TK: mkdtemp(); save JUPYTER_PATH
    TK->>UV: uv venv (requires-python)
    TK->>UV: uv pip install ipykernel + declared + missing Taegis packages
    TK->>IPK: python -m ipykernel install --prefix TMP/prefix --name taegis-magic-XXXXXXXX
    TK->>TK: JUPYTER_PATH = TMP/prefix/share/jupyter : old
    TK-->>CLI: kernel name
    CLI->>PM: execute_notebook(kernel_name=name)
    PM-->>CLI: result or exception
    CLI->>TK: exit
    TK->>TK: restore JUPYTER_PATH; rmtree(TMP)
```

How "register" and "replace" work:

- The kernelspec is installed under a temporary **prefix**, not the user's Jupyter
  directory. Prepending `<prefix>/share/jupyter` to `JUPYTER_PATH` makes
  `jupyter_client` (and therefore papermill) discover it. Nothing is written to
  `~/.local/share/jupyter`.
- "Replace" means the generated name is passed as `kernel_name`, overriding
  `--kernel` and the notebook's own kernelspec for this one execution. The output
  notebook keeps its original kernelspec metadata.
- Cleanup runs in a `finally`: `JUPYTER_PATH` is restored (or unset) and the
  temporary directory is deleted, including after a failed execution.

If `--virtual-environment` is supplied, the venv is created there and **kept**;
only the kernel registration and the rest of the temporary directory are removed.

## Design decisions

| Decision | Reason |
|---|---|
| `uv` for all environment work | Fast, handles interpreter selection from `requires-python`, one external dependency. |
| `JUPYTER_PATH` + `--prefix` rather than `ipykernel install --user` | No global side effects, nothing to uninstall if the process is killed, no name collisions between runs. |
| Tag-based cell lookup | Survives reordering and does not require the metadata to be the first cell. |
| Always add `taegis-magic` and `taegis-sdk-python` | The notebook template loads the magic, so a kernel without them fails at the first cell. Declared pins still win. |
| Metadata stays in the notebook, not in `.ipynb` metadata | Visible and editable in any front end; matches PEP 723 tooling expectations. |

## Limitations and open items

- **Concurrency:** `JUPYTER_PATH` is process-wide while a temporary kernel exists.
  Separate CLI processes are safe; two executions in one process are not.
- **Undeclared Taegis packages are unpinned**, so they resolve to the latest release,
  not the version running the CLI. A development checkout is not used. Options: pin to the
  host version, or install the local source for editable installs.
- **Interrupted runs:** a hard kill (SIGKILL) skips the `finally`, leaving a
  `taegis-magic-kernel-*` directory in the system temp dir. It is not registered
  anywhere, so it is inert.
- **No lockfile:** `pin` records versions of declared packages only, so a fully
  reproducible run is not guaranteed for transitive dependencies.
- **`keep=True`** exists on `temporary_kernel` for debugging but is not exposed as a CLI flag.
- **Marimo parity:** this was designed from the PEP alone. marimo's `sandbox.py` and the
  internal Notebook Sandboxing page were not consulted; compare against them before
  treating this as feature-equivalent.

## Testing

- `tests/test_dependencies.py`: parsing and rendering (including PEP 723 `script`
  type, multiple blocks, bad TOML), cell write/replace, `add`, `pin`, install command
  construction.
- `tests/test_kernel.py`: registration, `JUPYTER_PATH` handling and cleanup on success
  and failure, kept environments, required-package injection.
- Subprocess calls (`uv`, `ipykernel`) are mocked in unit tests. The full path was also
  verified by hand: a notebook declaring `tabulate==0.9.0` ran in the temporary venv and
  left no registration or temp files behind.
