"""Source 1 : Fakeddit (dataset académique de posts Reddit, Nakamura et al., LREC 2020).

Méthode : lecture des fichiers TSV téléchargés manuellement dans data/source/fakeddit/
(pas de requête réseau pour le texte ; seuls les liens d'images sont vérifiés).

Points clés :
- les fichiers sont volumineux (156 Mo pour le train) -> lecture par morceaux (chunksize) ;
- on extrait un ÉCHANTILLON ALÉATOIRE de `limit` lignes, reproductible (graine fixe),
  en excluant les lignes déjà extraites : chaque exécution apporte de nouvelles publications ;
- les labels sont ceux du dataset (supervision distante : le label vient du subreddit).
"""

from collections.abc import Iterator

import numpy as np
import pandas as pd

from app.extractors.base import BaseExtractor
from app.helpers.cleaning import to_iso_utc
from app.helpers.config import project_path
from app.helpers.schema import Publication, make_id

# Signification des codes de 6_way_label, déduite en phase 1 du croisement subreddit x label
# (le dépôt GitHub ne la documente pas)
SIX_WAY_LABELS = {
    0: "vrai",
    1: "satire_parodie",
    2: "contenu_trompeur",
    3: "usurpation",
    4: "contenu_manipule",
    5: "fausse_connexion",
}
TWO_WAY_LABELS = {0: "faux", 1: "vrai"}


def na_to_none(value):
    """pandas représente les cellules vides par NaN : on les convertit en None (null en JSON)."""
    return None if pd.isna(value) else value


class FakedditExtractor(BaseExtractor):
    name = "fakeddit"

    # ------------------------------------------------------------------ CONNEXION
    def _sample_rows(self) -> pd.DataFrame:
        """Tire au hasard `limit` lignes parmi tous les fichiers, sans charger tout en mémoire.

        Principe : on lit chaque fichier par morceaux ; chaque ligne éligible reçoit un nombre
        aléatoire, et on ne conserve à tout moment que les `limit` lignes ayant les plus petits
        nombres. Le résultat est un échantillon uniforme sur l'ensemble des fichiers, et la
        mémoire utilisée ne dépasse jamais un morceau + `limit` lignes.
        """
        limit = self.config.get("limit", 1000)
        if self.max_items is not None:            # l'option --limit est prioritaire sur la config
            limit = min(limit, self.max_items)
        chunksize = self.config.get("chunksize", 50_000)
        rng = np.random.default_rng(self.config.get("random_seed", 42))
        directory = project_path(self.config.get("source_dir", "data/source")) / self.config["directory"]

        kept = pd.DataFrame()
        for file_name in self.config["files"]:
            path = directory / file_name
            if not path.exists():
                # Erreur bloquante : le fichier doit être téléchargé manuellement (voir README)
                raise FileNotFoundError(f"Fichier Fakeddit introuvable : {path}")

            eligible_total = 0
            for chunk in pd.read_csv(path, sep="\t", chunksize=chunksize, dtype={"id": str}):
                # Éligible = a une image + pas déjà extrait lors d'une exécution précédente
                chunk = chunk[chunk["hasImage"].eq(True) & chunk["image_url"].notna()]
                chunk = chunk[~chunk["id"].map(lambda i: self.storage.is_known(make_id("fakeddit", i)))]
                eligible_total += len(chunk)

                chunk = chunk.assign(_file=file_name, _random=rng.random(len(chunk)))
                kept = pd.concat([kept, chunk]).nsmallest(limit, "_random")

            self.logger.info("%s : %d lignes éligibles (avec image, non extraites)", file_name, eligible_total)
        return kept

    def fetch(self) -> Iterator[dict]:
        sample = self._sample_rows()
        self.logger.info("Échantillon tiré : %d publications", len(sample))
        for row in sample.to_dict(orient="records"):
            yield row

    # ------------------------------------------------------------------ PARSING
    def parse(self, row: dict) -> Publication | None:
        post_id = na_to_none(row.get("id"))
        if not post_id:
            return None

        # Certaines lignes sont des commentaires (images retouchées de r/photoshopbattles) :
        # elles sont rattachées à un post via linked_submission_id
        linked = na_to_none(row.get("linked_submission_id"))
        url = (f"https://www.reddit.com/comments/{linked}/_/{post_id}" if linked
               else f"https://www.reddit.com/comments/{post_id}")

        two_way = int(row["2_way_label"])
        six_way = int(row["6_way_label"])

        return Publication(
            id=make_id("fakeddit", post_id),
            source="fakeddit",
            source_type="dataset",
            url=url,
            # domaine du lien partagé (ex. nytimes.com) : signal utile ; sinon reddit.com
            domain=na_to_none(row.get("domain")) or "reddit.com",
            title=na_to_none(row.get("title")),        # titre d'origine (avec ponctuation et majuscules)
            text=None,                                 # Fakeddit ne contient que des titres
            image_url=na_to_none(row.get("image_url")),
            published_at=to_iso_utc(na_to_none(row.get("created_utc"))),
            language="en",
            author=na_to_none(row.get("author")),
            label_raw=str(two_way),                    # valeur d'origine du dataset (pas de normalisation ici)
            label_source="distant_supervision",
            extra={
                "subreddit": na_to_none(row.get("subreddit")),
                "clean_title": na_to_none(row.get("clean_title")),
                "label_2_way": two_way,
                "label_2_way_name": TWO_WAY_LABELS[two_way],
                "label_3_way": int(row["3_way_label"]),
                "label_6_way": six_way,
                "label_6_way_name": SIX_WAY_LABELS.get(six_way),
                "score": na_to_none(row.get("score")),
                # lu en décimal par pandas à cause des cellules vides (2.0) -> entier
                "num_comments": None if pd.isna(row.get("num_comments")) else int(row["num_comments"]),
                "upvote_ratio": na_to_none(row.get("upvote_ratio")),
                "linked_submission_id": linked,
                "dataset_file": row.get("_file"),
            },
        )
