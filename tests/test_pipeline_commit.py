"""Which commit the catalogue records for a published day (pipeline_commit)."""

import json

import pytest

from opdi.output import published


@pytest.fixture
def no_git(monkeypatch):
    """No checkout around the package, no OPDI_COMMIT."""
    monkeypatch.delenv("OPDI_COMMIT", raising=False)
    monkeypatch.setattr(published, "_git_head", lambda folder: None)


def _installed(monkeypatch, info):
    class Dist:
        def read_text(self, name):
            return None if info is None else json.dumps(info)

    monkeypatch.setattr("importlib.metadata.distribution", lambda name: Dist())


def test_the_environment_variable_wins(monkeypatch):
    monkeypatch.setenv("OPDI_COMMIT", "abc123")
    monkeypatch.setattr(published, "_git_head", lambda folder: "fromgit")
    assert published.pipeline_commit() == "abc123"


def test_a_git_checkout_gives_its_head(monkeypatch):
    monkeypatch.delenv("OPDI_COMMIT", raising=False)
    monkeypatch.setattr(published, "_git_head", lambda folder: "fromgit")
    assert published.pipeline_commit() == "fromgit"


def test_an_install_from_git_gives_the_commit_pip_recorded(monkeypatch, no_git):
    """The container image installs with pip install "opdi @ git+https://..."."""
    _installed(
        monkeypatch,
        {"url": "https://github.com/euctrl-pru/OPDI.git",
         "vcs_info": {"vcs": "git", "commit_id": "0123456789abcdef0123456789abcdef01234567"}},
    )
    assert published.pipeline_commit() == "0123456789abcdef0123456789abcdef01234567"


def test_an_install_from_a_local_checkout_asks_git_there(monkeypatch):
    monkeypatch.delenv("OPDI_COMMIT", raising=False)
    asked = []

    def head(folder):
        asked.append(folder)
        return "localhead" if folder == "/src/opdi" else None

    monkeypatch.setattr(published, "_git_head", head)
    _installed(monkeypatch, {"url": "file:///src/opdi", "dir_info": {}})
    assert published.pipeline_commit() == "localhead"
    assert asked[-1] == "/src/opdi"


@pytest.mark.parametrize("info", [None, {"url": "https://example.org/opdi.tar.gz", "archive_info": {}}])
def test_otherwise_unknown(monkeypatch, no_git, info):
    _installed(monkeypatch, info)
    assert published.pipeline_commit() == "unknown"
