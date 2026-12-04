"""Client HTTP commun à toutes les sources.

Il centralise les règles de "bonne conduite" réseau :
- timeout sur chaque requête (le script ne reste jamais bloqué) ;
- nouvelles tentatives automatiques sur erreurs temporaires (429, 5xx, coupure réseau),
  avec un délai croissant et en respectant l'en-tête Retry-After du serveur ;
- pause minimale entre deux requêtes vers un même domaine (pour ne pas surcharger un site) ;
- User-Agent explicite ;
- vérification de robots.txt avant de lire une page web (scraping).
"""

import time
import urllib.robotparser
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from app.helpers.logger import get_logger

logger = get_logger(__name__)

# Codes HTTP "temporaires" qui méritent une nouvelle tentative
RETRY_STATUS_CODES = (429, 500, 502, 503, 504)

# Compteurs du PROCESSUS (KPI de coût, étape 6) : requêtes envoyées et octets reçus.
# Dans Airflow, chaque tâche s'exécute dans son propre processus : ces compteurs mesurent donc
# exactement la tâche en cours. Les nouvelles tentatives automatiques d'urllib3 ne sont pas comptées.
COMPTEURS = {"requetes": 0, "octets_recus": 0}


def reinitialise_compteurs() -> None:
    COMPTEURS.update(requetes=0, octets_recus=0)


def _compte_reponse(reponse: requests.Response, *args, **kwargs) -> None:
    """Hook appelé par requests à chaque réponse.

    Taille : en-tête Content-Length (taille réellement transférée, compressée le cas échéant).
    On ne lit JAMAIS le contenu ici : cela casserait les téléchargements en flux (stream=True).
    Limite assumée : une réponse sans Content-Length (envoi « chunked ») n'est pas comptée en
    octets ; le volume est donc une estimation basse.
    """
    COMPTEURS["requetes"] += 1
    taille = reponse.headers.get("Content-Length")
    if taille and taille.isdigit():
        COMPTEURS["octets_recus"] += int(taille)


class HttpClient:
    def __init__(self, user_agent: str, timeout: float = 15, max_retries: int = 3,
                 backoff_factor: float = 2, pause_between_requests: float = 1.0,
                 domain_pauses: dict[str, float] | None = None):
        self.user_agent = user_agent
        self.timeout = timeout
        self.pause = pause_between_requests
        self.domain_pauses = domain_pauses or {}      # ex. {"redd.it": 0.2}
        self._last_request_at: dict[str, float] = {}   # domaine -> horodatage de la dernière requête
        self._robots: dict[str, urllib.robotparser.RobotFileParser] = {}

        # Stratégie de nouvelles tentatives gérée par urllib3 (la couche sous requests)
        retry = Retry(
            total=max_retries,
            # Erreur de CONNEXION (serveur inexistant, DNS) : souvent définitive -> 1 seul nouvel essai.
            # Les erreurs de lecture et les codes 429/5xx gardent `total` essais.
            connect=min(1, max_retries),
            backoff_factor=backoff_factor,          # attente : backoff * 2^(n-1) secondes
            status_forcelist=RETRY_STATUS_CODES,
            allowed_methods=("GET", "HEAD"),
            respect_retry_after_header=True,        # si le serveur dit "réessayez dans 30 s", on obéit
            raise_on_status=False,                  # après la dernière tentative, on renvoie la réponse
        )
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": user_agent})
        self.session.hooks["response"].append(_compte_reponse)   # KPI de coût (requêtes, volume)
        adapter = HTTPAdapter(max_retries=retry)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)

    # ------------------------------------------------------------------ requêtes
    def _pause_for(self, domain: str) -> float:
        """Pause à appliquer pour un domaine : exception de la config (par suffixe) ou pause par défaut.

        Ex. avec domain_pauses = {"redd.it": 0.2} : "preview.redd.it" -> 0.2 ; "lemonde.fr" -> 1.0
        """
        for suffix, pause in self.domain_pauses.items():
            if domain == suffix or domain.endswith("." + suffix):
                return pause
        return self.pause

    def _wait_for_domain(self, url: str) -> None:
        """Respecte la pause minimale entre deux requêtes vers le même domaine."""
        domain = urlparse(url).netloc
        pause = self._pause_for(domain)
        elapsed = time.monotonic() - self._last_request_at.get(domain, 0.0)
        if elapsed < pause:
            time.sleep(pause - elapsed)
        self._last_request_at[domain] = time.monotonic()

    def get(self, url: str, params: dict | None = None, stream: bool = False) -> requests.Response:
        """GET avec timeout, nouvelles tentatives et pause par domaine.

        Lève requests.RequestException en cas d'échec réseau définitif :
        c'est à l'appelant de décider s'il ignore l'élément ou arrête la source.
        """
        self._wait_for_domain(url)
        # On ne journalise jamais `params` : ils peuvent contenir la clé API
        logger.debug("GET %s", url)
        return self.session.get(url, params=params, timeout=self.timeout, stream=stream)

    # ------------------------------------------------------------------ robots.txt
    def is_allowed(self, url: str) -> bool:
        """True si le robots.txt du site autorise notre User-Agent à lire cette URL.

        Le fichier robots.txt de chaque domaine est téléchargé une seule fois (cache).
        S'il est absent (404) ou injoignable, la convention est de considérer l'accès autorisé.
        """
        parts = urlparse(url)
        base = f"{parts.scheme}://{parts.netloc}"
        if base not in self._robots:
            parser = urllib.robotparser.RobotFileParser()
            try:
                response = self.get(base + "/robots.txt")
                lines = response.text.splitlines() if response.status_code == 200 else []
            except requests.RequestException as exc:
                logger.warning("robots.txt injoignable pour %s (%s) : accès considéré autorisé", base, exc)
                lines = []
            parser.parse(lines)
            self._robots[base] = parser
        return self._robots[base].can_fetch(self.user_agent, url)

    def close(self) -> None:
        self.session.close()


def build_http_client(general_config: dict) -> HttpClient:
    """Crée un HttpClient à partir de la section `general` de config.yaml."""
    return HttpClient(
        user_agent=general_config["user_agent"],
        timeout=general_config.get("timeout", 15),
        max_retries=general_config.get("max_retries", 3),
        backoff_factor=general_config.get("backoff_factor", 2),
        pause_between_requests=general_config.get("pause_between_requests", 1.0),
        domain_pauses=general_config.get("domain_pauses"),
    )
