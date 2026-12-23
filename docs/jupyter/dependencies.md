# Taegis Magic

## Notebook Dependencies

**Note**: Each block represents a Jupyter Notebook cell unless it is marked `bash`.

A notebook can list the Python packages it needs inside the notebook itself.  Taegis Magic reads that list and builds an environment before the notebook runs, so the notebook behaves the same on your laptop, a teammate's machine, and an automation server.

This feature requires the [uv](https://docs.astral.sh/uv/) command to be installed.

Find an example notebook with these examples in [Dependencies](notebooks/Dependencies.ipynb)

### Declaring Dependencies

Add a code cell with the tag `pyproject` and put the requirements in a comment block.  The block uses the same format as [PEP 723](https://peps.python.org/pep-0723/) inline script metadata, and its content is TOML like the `[project]` section of a `pyproject.toml`.

```
# /// notebook
# requires-python = ">=3.9"
# dependencies = [
#     "pandas==2.3.3",
#     "tabulate==0.9.0",
# ]
# ///
```

* `dependencies` is a list of requirements.  Pin a version (`pandas==2.3.3`) for a repeatable run, or leave it open (`pandas>=2`) to accept newer releases.
* `requires-python` is the Python version the notebook supports.  It is used when Taegis Magic has to create a new environment.
* The cell must have the tag `pyproject`.  The cell can be anywhere in the notebook, but the first cell is a good place.  To add a tag in JupyterLab, open the property inspector (gear icon) and add `pyproject` under Cell Tags.
* A notebook can only have one block.

### Adding Dependencies From the Command Line

You do not have to write the block by hand.  `taegis notebook dependencies add` creates the cell if the notebook does not have one yet.

```bash
taegis notebook dependencies add my_notebook.ipynb "pandas==2.3.3" "tabulate==0.9.0" --requires-python ">=3.9"
```

Adding a requirement for a package that is already listed replaces the old entry.

### Pinning Versions

Once the notebook works, lock in the versions you tested with.  `pin` looks up the installed version of each package you listed and rewrites the requirement to match.

```bash
taegis notebook dependencies pin my_notebook.ipynb
```

For example, `"pandas>=2"` becomes `"pandas==2.3.3"`.  Only the packages you listed are pinned.  Packages that are not installed are left as written and a warning is shown.  To read the installed versions from a different environment, use `--virtual-environment`.

### Running a Notebook With Its Dependencies

`taegis notebook execute` has two ways to use the declared dependencies.

#### Temporary Kernel

```bash
taegis notebook execute my_notebook.ipynb --temporary-kernel
```

This is the recommended option.  For this one run, Taegis Magic

1. creates a new virtual environment,
2. installs the notebook's dependencies into it,
3. runs the notebook in that environment, and
4. deletes the environment afterwards.

Your own Python environment and Jupyter kernels are not changed.  The output notebook keeps the kernel it had before the run.

`taegis-magic` and `taegis-sdk-python` are always installed in the temporary environment, so `%load_ext taegis_magic` works even if you did not list them.  If you list them yourself, with a version, your version is used.

> Note: `--temporary-kernel` replaces any `--kernel` option for that run.

To keep the environment after the run, or to reuse it, give it a location:

```bash
taegis notebook execute my_notebook.ipynb --temporary-kernel --virtual-environment .venv
```

The kernel is still removed after the run, but the `.venv` folder is kept.

#### Install Into an Existing Environment

```bash
taegis notebook execute my_notebook.ipynb --virtual-environment .venv
```

Without `--temporary-kernel`, the dependencies are installed into `--virtual-environment` (created if it does not exist) or, if that option is not used, into the Python environment that is running `taegis`.  The notebook then runs with the normal kernel.  This changes that environment, so it is best suited to containers and automation.  Use `--no-install-dependencies` to skip the install step.

### Troubleshooting

| Message | Meaning |
|---|---|
| `uv is required to ...` | Install [uv](https://docs.astral.sh/uv/) and make sure it is on your `PATH`. |
| `Multiple notebook/script blocks found` | The `pyproject` cell has more than one `# /// notebook` block.  Keep one. |
| `Invalid TOML in notebook metadata block` | A line in the block is not valid TOML, such as a missing quote or comma. |
| `Notebook dependencies must be a list of strings` | `dependencies` must be a list: `["pandas==2.3.3"]`. |
| `ModuleNotFoundError` when running | The package is not in `dependencies`.  Add it with `taegis notebook dependencies add`. |
