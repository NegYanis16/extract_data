"""Tests de l'orchestrateur : sélection des sources et codes de sortie."""

import pytest

import run_extraction
from app.helpers.config import ConfigError

CONFIG = {"sources": {"rss": {"enabled": True}, "factcheck": {"enabled": False}, "fakeddit": {}}}


def test_select_sources_uses_enabled_flag_by_default():
    assert run_extraction.select_sources(CONFIG, None) == ["rss", "fakeddit"]


def test_select_sources_explicit_list():
    assert run_extraction.select_sources(CONFIG, " rss , factcheck ") == ["rss", "factcheck"]


def test_select_sources_unknown_name():
    with pytest.raises(ConfigError, match="twitter"):
        run_extraction.select_sources(CONFIG, "rss,twitter")


def test_main_returns_2_on_config_error():
    assert run_extraction.main(["--config", "absent.yaml"]) == run_extraction.EXIT_CONFIG_ERROR
    assert run_extraction.main(["--sources", "twitter"]) == run_extraction.EXIT_CONFIG_ERROR


class _FakeExtractor:
    """Extracteur factice : réussit ou échoue selon son nom."""

    def __init__(self, name, fail):
        self.name, self.fail = name, fail

    def __call__(self, *args, **kwargs):
        return self

    def run(self):
        from app.extractors.base import ExtractionStats
        return ExtractionStats(source=self.name, fetched=1, written=0 if self.fail else 1, failed=self.fail)


@pytest.mark.parametrize("fail, expected", [(False, 0), (True, 1)])
def test_main_exit_code_reflects_source_failure(monkeypatch, tmp_path, fail, expected):
    monkeypatch.setattr(run_extraction, "EXTRACTORS",
                        {"rss": _FakeExtractor("rss", False), "fakeddit": _FakeExtractor("fakeddit", fail)})
    monkeypatch.setattr(run_extraction, "project_path", lambda rel: tmp_path / rel)   # sorties isolées
    assert run_extraction.main(["--sources", "rss,fakeddit"]) == expected
    assert list((tmp_path / "logs" / "runs").glob("run_*.json"))                   # bilan écrit
