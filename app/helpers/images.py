"""Validation des liens d'images (sans téléchargement complet).

Choix de l'étape 2 : on vérifie seulement que le lien est exploitable.
Le téléchargement des images se fera à l'étape de transformation.

Contrôles effectués :
1. le serveur répond HTTP 200 ;
2. l'en-tête Content-Type annonce une image ;
3. les premiers octets sont lisibles par Pillow (format réel + dimensions).
"""

from dataclasses import dataclass
from io import BytesIO

import requests
from PIL import Image

from app.helpers.http_client import HttpClient

MAX_BYTES = 64 * 1024  # 64 Ko suffisent à Pillow pour lire l'en-tête d'une image


@dataclass
class ImageCheck:
    status: str                 # "ok" ou cause du rejet (http_404, pas_une_image, timeout…)
    format: str | None = None   # JPEG, PNG, WEBP…
    width: int | None = None
    height: int | None = None


def check_image_url(http: HttpClient, url: str | None) -> ImageCheck:
    """Vérifie qu'une URL pointe vers une image exploitable. Ne lève jamais d'exception."""
    if not url or not isinstance(url, str) or not url.startswith(("http://", "https://")):
        return ImageCheck(status="url_absente")

    try:
        # stream=True : on ne télécharge pas tout, on lit seulement le début
        with http.get(url, stream=True) as response:
            if response.status_code != 200:
                return ImageCheck(status=f"http_{response.status_code}")
            # Certains hébergeurs (Imgur) redirigent une image supprimée vers une image
            # générique "removed.png" : elle répondrait 200 + image/png alors qu'elle n'est plus là
            if response.history and "removed" in response.url.rsplit("/", 1)[-1]:
                return ImageCheck(status="image_supprimee")
            content_type = response.headers.get("Content-Type", "")
            if not content_type.startswith("image/"):
                return ImageCheck(status="pas_une_image")

            head = b""
            for chunk in response.iter_content(8192):
                head += chunk
                if len(head) >= MAX_BYTES:
                    break

        image = Image.open(BytesIO(head))  # lit l'en-tête uniquement
        return ImageCheck(status="ok", format=image.format, width=image.width, height=image.height)

    except requests.exceptions.Timeout:
        return ImageCheck(status="timeout")
    except requests.RequestException as exc:
        return ImageCheck(status=f"erreur_reseau:{type(exc).__name__}")
    except Exception as exc:  # Pillow ne reconnaît pas le contenu
        return ImageCheck(status=f"illisible:{type(exc).__name__}")
