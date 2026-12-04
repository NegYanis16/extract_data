"""Outils partagés par tous les tests (pytest charge ce fichier automatiquement).

Principe : les tests n'accèdent JAMAIS au réseau. Un faux client HTTP (FakeHttp) renvoie
des réponses préparées à l'avance pour chaque URL. Les tests sont donc rapides,
reproductibles et indépendants de la disponibilité des sites.
"""

from io import BytesIO

import pytest
import requests
from PIL import Image

GENERAL_CONFIG = {"check_images": True}


def make_image_bytes(fmt: str = "PNG", size: tuple[int, int] = (64, 32)) -> bytes:
    """Fabrique une vraie petite image en mémoire."""
    buffer = BytesIO()
    Image.new("RGB", size, color="red").save(buffer, format=fmt)
    return buffer.getvalue()


class FakeResponse:
    """Imite les attributs de requests.Response utilisés par le projet."""

    def __init__(self, status_code=200, content=b"", headers=None, json_data=None,
                 url="", history=None):
        self.status_code = status_code
        self.content = content
        self.headers = headers or {}
        self._json = json_data
        self.url = url
        self.history = history or []

    @property
    def text(self):
        return self.content.decode("utf-8", errors="replace")

    def json(self):
        if self._json is None:
            raise ValueError("pas de JSON")
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} Error for url: {self.url}")

    def iter_content(self, chunk_size=8192):
        for i in range(0, len(self.content), chunk_size):
            yield self.content[i:i + chunk_size]

    def close(self):
        pass

    # permet "with http.get(...) as response:"
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeHttp:
    """Faux HttpClient : associe des URL (préfixes) à des réponses ou à des exceptions."""

    def __init__(self, routes=None, disallowed=()):
        self.routes = routes or {}          # préfixe d'URL -> FakeResponse | Exception | callable
        self.disallowed = set(disallowed)   # URL interdites par "robots.txt"
        self.calls = []                     # historique des URL demandées

    def get(self, url, params=None, stream=False):
        self.calls.append(url)
        for prefix, answer in self.routes.items():
            if url.startswith(prefix):
                if callable(answer) and not isinstance(answer, FakeResponse):
                    answer = answer(url, params)
                if isinstance(answer, Exception):
                    raise answer
                if not answer.url:
                    answer.url = url
                return answer
        return FakeResponse(status_code=404, url=url)

    def is_allowed(self, url):
        return url not in self.disallowed


def image_response(fmt="PNG"):
    return FakeResponse(200, make_image_bytes(fmt), {"Content-Type": f"image/{fmt.lower()}"})


@pytest.fixture
def raw_dir(tmp_path):
    """Dossier de sortie temporaire, différent à chaque test."""
    return tmp_path / "raw"
