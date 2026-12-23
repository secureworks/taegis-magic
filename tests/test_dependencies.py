import json
from unittest.mock import MagicMock, patch

import nbformat
import pytest

from taegis_magic.core import dependencies
from taegis_magic.core.dependencies import (
    add_dependencies,
    build_document,
    install_dependencies,
    parse_block,
    pin,
    read,
    render_block,
)

BLOCK = (
    "# /// notebook\n"
    '# requires-python = ">=3.9"\n'
    "# dependencies = [\n"
    '#     "pandas==2.3.3",\n'
    "# ]\n"
    "# ///\n"
)


def make_notebook(path, cells=None):
    nb = nbformat.v4.new_notebook()
    nb.cells = cells or []
    nbformat.write(nb, str(path))
    return path


def pyproject_cell(source):
    cell = nbformat.v4.new_code_cell(source=source)
    cell.metadata["tags"] = ["pyproject"]
    return cell


# -- parsing / rendering -----------------------------------------------------


def test_parse_block_reads_toml():
    assert parse_block(BLOCK) == {
        "requires-python": ">=3.9",
        "dependencies": ["pandas==2.3.3"],
    }


def test_parse_block_accepts_pep_723_script_type():
    assert parse_block(BLOCK.replace("notebook", "script")) == parse_block(BLOCK)


def test_parse_block_ignores_other_types_and_missing_block():
    assert parse_block("import pandas\n") is None
    assert parse_block(BLOCK.replace("notebook", "other")) is None


def test_parse_block_rejects_multiple_blocks():
    with pytest.raises(ValueError, match="Multiple"):
        parse_block(BLOCK + "\n" + BLOCK)


def test_parse_block_rejects_invalid_toml():
    with pytest.raises(ValueError, match="Invalid TOML"):
        parse_block("# /// notebook\n# dependencies = [\n# ///\n")


def test_render_block_round_trips_and_is_pep_723_shaped():
    document = {"requires-python": ">=3.11", "dependencies": ["a==1", "b==2"]}
    rendered = render_block(document)

    lines = rendered.splitlines()
    assert lines[0] == "# /// notebook"
    assert lines[-1] == "# ///"
    assert all(line == "#" or line.startswith("# ") for line in lines)
    assert not any(line != line.rstrip() for line in lines)  # no trailing whitespace
    assert parse_block(rendered) == document


def test_render_block_does_not_double_quote_dependencies():
    assert '"\\"' not in render_block(build_document(["pandas==2.3.3"]))


# -- notebook access ---------------------------------------------------------


def test_read_returns_none_without_tagged_cell(tmp_path):
    nb = make_notebook(tmp_path / "n.ipynb", [nbformat.v4.new_code_cell(BLOCK)])
    assert read(nb) is None


def test_read_returns_document(tmp_path):
    nb = make_notebook(tmp_path / "n.ipynb", [pyproject_cell(BLOCK)])
    assert (read(nb) or {})["dependencies"] == ["pandas==2.3.3"]


def test_add_dependencies_creates_cell_at_top(tmp_path):
    nb = make_notebook(tmp_path / "n.ipynb", [nbformat.v4.new_code_cell("print(1)")])

    add_dependencies(nb, ["pandas==2.3.3"], requires_python=">=3.9")

    cells = nbformat.read(str(nb), as_version=4).cells
    assert cells[0].metadata["tags"] == ["pyproject"]
    assert cells[1].source == "print(1)"
    assert read(nb) == {"requires-python": ">=3.9", "dependencies": ["pandas==2.3.3"]}


def test_add_dependencies_replaces_existing_requirement(tmp_path):
    nb = make_notebook(tmp_path / "n.ipynb", [pyproject_cell(BLOCK)])

    add_dependencies(nb, ["Pandas==3.0.0", "tabulate==0.9.0"])

    cells = nbformat.read(str(nb), as_version=4).cells
    assert len(cells) == 1  # replaced in place, not duplicated
    assert (read(nb) or {})["dependencies"] == ["Pandas==3.0.0", "tabulate==0.9.0"]


# -- pinning -----------------------------------------------------------------


def test_pin_pins_only_declared_dependencies(tmp_path):
    source = render_block({"dependencies": ["pandas", "missing-pkg", "Tabulate>=0.8"]})
    nb = make_notebook(tmp_path / "n.ipynb", [pyproject_cell(source)])
    freeze = "pandas==2.3.3\ntabulate==0.9.0\nnumpy==2.0.0\n"

    with patch(
        "taegis_magic.core.dependencies.subprocess.run",
        return_value=MagicMock(stdout=freeze),
    ):
        pin(nb)

    assert (read(nb) or {})["dependencies"] == [
        "pandas==2.3.3",
        "missing-pkg",
        "tabulate==0.9.0",
    ]


def test_pin_requires_a_block(tmp_path):
    nb = make_notebook(tmp_path / "n.ipynb")
    with pytest.raises(ValueError, match="no dependency block"):
        pin(nb)


# -- installation ------------------------------------------------------------


def test_install_dependencies_creates_environment_and_installs(tmp_path):
    notebook = tmp_path / "notebook.ipynb"
    notebook.write_text(
        json.dumps(
            {
                "cells": [
                    {
                        "cell_type": "code",
                        "id": "dependencies",
                        "execution_count": None,
                        "outputs": [],
                        "metadata": {"tags": ["pyproject"]},
                        "source": [
                            "# /// notebook\n",
                            '# dependencies = ["pandas"]\n',
                            "# ///\n",
                        ],
                    }
                ],
                "metadata": {},
                "nbformat": 4,
                "nbformat_minor": 5,
            }
        )
    )
    environment = tmp_path / ".venv"

    with patch("taegis_magic.core.dependencies.subprocess.run") as run:
        install_dependencies(str(notebook), str(environment))

    assert run.call_count == 2
    assert run.call_args_list[0].args[0] == ["uv", "venv", str(environment)]
    assert run.call_args_list[1].args[0] == [
        "uv",
        "pip",
        "install",
        "--python",
        str(dependencies._python_path(environment)),
        "--upgrade",
        "pandas",
    ]


def test_install_passes_requires_python_to_new_environment(tmp_path):
    nb = make_notebook(tmp_path / "n.ipynb", [pyproject_cell(BLOCK)])
    environment = tmp_path / ".venv"

    with patch("taegis_magic.core.dependencies.subprocess.run") as run:
        install_dependencies(str(nb), str(environment))

    assert run.call_args_list[0].args[0] == [
        "uv",
        "venv",
        str(environment),
        "--python",
        ">=3.9",
    ]


def test_install_dependencies_skips_notebook_without_metadata(tmp_path):
    notebook = make_notebook(tmp_path / "notebook.ipynb")

    with patch("taegis_magic.core.dependencies.subprocess.run") as run:
        install_dependencies(str(notebook), str(tmp_path / ".venv"))

    run.assert_not_called()


def test_install_rejects_non_list_dependencies(tmp_path):
    nb = make_notebook(
        tmp_path / "n.ipynb",
        [pyproject_cell('# /// notebook\n# dependencies = "pandas"\n# ///\n')],
    )
    with pytest.raises(ValueError, match="list of strings"):
        install_dependencies(str(nb), str(tmp_path / ".venv"))
