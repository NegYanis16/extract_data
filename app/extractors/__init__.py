"""Registre des extracteurs disponibles : nom dans config.yaml -> classe."""

from app.extractors.factcheck import FactCheckExtractor
from app.extractors.fakeddit import FakedditExtractor
from app.extractors.rss import RssExtractor

EXTRACTORS = {
    "fakeddit": FakedditExtractor,
    "factcheck": FactCheckExtractor,
    "rss": RssExtractor,
}
