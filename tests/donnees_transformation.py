"""Mini jeu de données brutes pour tester la transformation.

9 publications au format de l'extraction (étape 2), chacune illustrant un cas réel rencontré :

| id   | cas testé                                                             | devenir attendu           |
|------|-----------------------------------------------------------------------|---------------------------|
| fc1  | vérification Le Monde "FAUX", image valide, texte = réponse du fact-checker | faux, multimodale    |
| fc2  | PolitiFact "Half True", date absente (claim_date dispo), image en 403 | incertain -> exclu        |
| fc3  | même affirmation que fc1, vérification plus ANCIENNE                  | supprimée (doublon)       |
| fc4  | verdict rédigé sans verdict explicite                                 | non_reconnu -> exclu      |
| fk1  | titre bouche-trou "Cutouts"                                           | supprimée                 |
| fk2  | image retouchée (contenu_manipule), titre court                       | faux, multimodale         |
| fk3  | vrai, lien d'image mort                                               | vrai, texte seul          |
| fk4  | image trop petite (50 px)                                             | vrai, texte seul          |
| rss1 | article Le Monde                                                      | pas de label -> inference |
"""

import json
from pathlib import Path


def _publication(id_, source, source_type, title, **champs):
    base = {
        "id": id_, "source": source, "source_type": source_type, "url": f"https://exemple.fr/{id_}",
        "domain": "exemple.fr", "title": title, "text": None, "image_url": f"https://img.exemple.fr/{id_}.jpg",
        "image_status": "ok", "image_format": "JPEG", "image_width": 800, "image_height": 600,
        "published_at": "2026-11-01T10:00:00Z", "language": "fr", "author": None, "label_raw": None,
        "label_source": "none", "extra": {}, "collected_at": "2026-11-13T12:00:00Z", "has_image": True,
    }
    base.update(champs)
    return base


PUBLICATIONS = [
    _publication("fc1", "factcheck_lemonde.fr", "api", "L’État rachète des hôtels pour les migrants",
                 text="Non, l'État ne rachète pas d'hôtels", label_raw="FAUX", label_source="fact_checker",
                 published_at="2026-11-05T10:00:00Z",
                 extra={"claimant": "Un site", "claim_date": "2026-11-01T00:00:00Z", "publisher_name": "Le Monde"}),
    _publication("fc2", "factcheck_politifact.com", "api", "Taxes doubled last year", language="en",
                 label_raw="Half True", label_source="fact_checker", published_at=None,
                 image_status="page_http_403", image_url=None, image_width=None, image_height=None,
                 extra={"claim_date": "2025-01-01T00:00:00Z"}),
    _publication("fc3", "factcheck_lemonde.fr", "api", "L'état rachète des hôtels pour les migrants !",
                 label_raw="Faux", label_source="fact_checker", published_at="2026-01-01T10:00:00Z"),
    _publication("fc4", "factcheck_liberation.fr", "api", "Le décret n'a jamais été publié",
                 label_raw="Le gouvernement dément formellement.", label_source="fact_checker"),
    _publication("fk1", "fakeddit", "dataset", "Cutouts", language="en", label_raw="0",
                 label_source="distant_supervision", extra={"label_6_way_name": "contenu_manipule"}),
    _publication("fk2", "fakeddit", "dataset", "My potato", language="en", label_raw="0",
                 label_source="distant_supervision", extra={"label_6_way_name": "contenu_manipule", "subreddit": "psbattle_artwork"}),
    _publication("fk3", "fakeddit", "dataset", "Firefighters rescue a cat from a tree", language="en",
                 label_raw="1", label_source="distant_supervision", image_status="http_404",
                 image_width=None, image_height=None, extra={"label_6_way_name": "vrai"}),
    _publication("fk4", "fakeddit", "dataset", "Tiny image post here today", language="en", label_raw="1",
                 label_source="distant_supervision", image_width=50, image_height=400,
                 extra={"label_6_way_name": "vrai"}),
    _publication("rss1", "rss_lemonde", "rss", "Budget : le gouvernement présente son plan",
                 text="Chapô de l’article", extra={"feed": "lemonde"}),
]


def ecrit_donnees_brutes(raw_dir: Path, publications=PUBLICATIONS) -> None:
    """Écrit les publications dans raw_dir/<type>/2026-11-13.jsonl, comme le fait l'extraction."""
    for pub in publications:
        dossier = raw_dir / pub["source"].split("_")[0]
        dossier.mkdir(parents=True, exist_ok=True)
        with (dossier / "2026-11-13.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(pub, ensure_ascii=False) + "\n")
