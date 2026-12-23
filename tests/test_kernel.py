import os
from pathlib import Path
from unittest.mock import patch

import nbformat
import pytest

from taegis_magic.core.dependencies import _python_path
from taegis_magic.core.kernel import kernel_requirements, temporary_kernel

BLOCK = (
    "# /// notebook\n"
    '# requires-python = ">=3.11"\n'
    '# dependencies = ["pandas==2.3.3"]\n'
    "# ///\n"
)


@pytest.fixture
def notebook(tmp_path):
    cell = nbformat.v4.new_code_cell(BLOCK)
    cell.metadata["tags"] = ["pyproject"]
    nb = nbformat.v4.new_notebook()
    nb.cells = [cell]
    path = tmp_path / "n.ipynb"
    nbformat.write(nb, str(path))
    return path


def test_temporary_kernel_registers_then_cleans_up(notebook, monkeypatch):
    monkeypatch.setenv("JUPYTER_PATH", "/existing")
    calls = []

    with (
        patch(
            "taegis_magic.core.dependencies.subprocess.run",
            side_effect=lambda cmd, **kw: calls.append(cmd),
        ),
        patch(
            "taegis_magic.core.kernel.subprocess.run",
            side_effect=lambda cmd, **kw: calls.append(cmd),
        ),
        temporary_kernel(notebook) as name,
    ):
        assert name.startswith("taegis-magic-")
        jupyter_path = os.environ["JUPYTER_PATH"].split(os.pathsep)
        assert jupyter_path[1] == "/existing"
        tmpdir = Path(jupyter_path[0]).parents[1].parent
        assert tmpdir.exists()

    # venv created for requires-python, requirements + ipykernel installed,
    # kernelspec installed under the temporary prefix
    assert calls[0][:2] == ["uv", "venv"] and calls[0][-2:] == ["--python", ">=3.11"]
    assert calls[1][:3] == ["uv", "pip", "install"]
    assert calls[1][5:] == [
        "--upgrade",
        "ipykernel",
        "pandas==2.3.3",
        "taegis-magic",
        "taegis-sdk-python",
    ]
    assert calls[2][1:4] == ["-m", "ipykernel", "install"]
    assert name in calls[2]

    assert os.environ["JUPYTER_PATH"] == "/existing"
    assert not tmpdir.exists()


def test_temporary_kernel_cleans_up_on_error_and_unsets_jupyter_path(
    notebook, monkeypatch
):
    monkeypatch.delenv("JUPYTER_PATH", raising=False)
    seen = {}

    with (
        patch("taegis_magic.core.dependencies.subprocess.run"),
        patch("taegis_magic.core.kernel.subprocess.run"),
        pytest.raises(RuntimeError),
        temporary_kernel(notebook),
    ):
        seen["tmp"] = Path(os.environ["JUPYTER_PATH"]).parents[1].parent
        raise RuntimeError("boom")

    assert "JUPYTER_PATH" not in os.environ
    assert not seen["tmp"].exists()


def test_temporary_kernel_uses_given_environment_and_keeps_it(notebook, tmp_path):
    environment = tmp_path / "env"

    with (
        patch("taegis_magic.core.dependencies.subprocess.run"),
        patch("taegis_magic.core.kernel.subprocess.run") as kernel_run,
        temporary_kernel(notebook, environment),
    ):
        pass

    assert kernel_run.call_args.args[0][0] == str(_python_path(environment))


def test_kernel_requirements_adds_missing_required_packages():
    assert kernel_requirements(["pandas"]) == [
        "ipykernel",
        "pandas",
        "taegis-magic",
        "taegis-sdk-python",
    ]


def test_kernel_requirements_keeps_declared_pins():
    declared = ["Taegis_Magic==2026.6.8", "taegis-sdk-python>=1.6,<2"]
    assert kernel_requirements(declared) == ["ipykernel", *declared]


def test_kernel_requirements_adds_only_the_missing_one():
    assert kernel_requirements(["taegis-sdk-python==1.6.18"]) == [
        "ipykernel",
        "taegis-sdk-python==1.6.18",
        "taegis-magic",
    ]
