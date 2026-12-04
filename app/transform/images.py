"""Étape 4 du pipeline : IMAGES et vérification de l'association texte-image.

Sans option (par défaut) :
    on travaille sur les URL et le statut de validation de l'extraction.
Avec l'option --download-images :
    telecharge_image() récupère chaque image valide, vérifie son contenu avec Pillow,
    calcule son empreinte SHA-256 et l'enregistre sous data/images/<empreinte>.<ext>.
    L'empreinte détecte une MÊME image publiée sous des URL différentes.

Dans les deux cas, valide_image() décide si l'image est exploitable POUR CETTE publication :
    - statut d'extraction "ok" (lien vivant, image lisible) ;
    - largeur et hauteur >= min_size_px ;
    - image non partagée par plus de N publications (sinon : image générique,
      elle ne dit rien de la publication et casserait l'association texte-image).
"""

import hashlib
import json
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path

import pandas as pd
import requests
from PIL import Image

from app.helpers.http_client import HttpClient
from app.helpers.logger import get_logger
from app.transform.journal import JournalTransformation

logger = get_logger("transform.images")

EXTENSIONS = {"JPEG": "jpg", "PNG": "png", "WEBP": "webp", "GIF": "gif"}


# =============================================================================
# Téléchargement (option --download-images)
# =============================================================================
@dataclass
class ImageTelechargee:
    statut: str                      # "ok" ou cause de l'échec
    empreinte: str | None = None     # SHA-256 du contenu
    chemin: str | None = None        # chemin relatif du fichier enregistré
    format: str | None = None


def telecharge_image(http: HttpClient, url: str, dossier: Path, formats_autorises: list[str],
                     taille_max_mo: float) -> ImageTelechargee:
    """Télécharge une image, vérifie son contenu, l'enregistre sous son empreinte.

    Ne lève jamais d'exception : renvoie toujours un statut.
    """
    taille_max = int(taille_max_mo * 1024 * 1024)
    try:
        with http.get(url, stream=True) as reponse:
            if reponse.status_code != 200:
                return ImageTelechargee(statut=f"http_{reponse.status_code}")
            contenu = bytearray()
            for morceau in reponse.iter_content(64 * 1024):
                contenu.extend(morceau)
                if len(contenu) > taille_max:
                    return ImageTelechargee(statut="trop_volumineuse")
    except requests.RequestException as exc:
        return ImageTelechargee(statut=f"erreur_reseau:{type(exc).__name__}")

    contenu = bytes(contenu)
    try:
        image = Image.open(BytesIO(contenu))
        format_image = image.format
        image.verify()                       # vérifie l'intégrité complète du fichier
    except Exception:
        return ImageTelechargee(statut="fichier_corrompu")
    if format_image not in formats_autorises:
        return ImageTelechargee(statut=f"format_refuse:{format_image}")

    # Le nom du fichier EST son empreinte : deux URL donnant la même image -> un seul fichier
    empreinte = hashlib.sha256(contenu).hexdigest()
    fichier = dossier / f"{empreinte}.{EXTENSIONS[format_image]}"
    if not fichier.exists():
        fichier.write_bytes(contenu)
    return ImageTelechargee(statut="ok", empreinte=empreinte, chemin=fichier.name, format=format_image)


class IndexImages:
    """Mémoire des téléchargements : URL -> résultat (empreinte, fichier, statut).

    Rend le pipeline reproductible et rapide : une image déjà traitée n'est jamais
    retéléchargée, même si son lien a disparu depuis.
    """

    def __init__(self, dossier: Path):
        self.chemin = dossier / "index.json"
        self.donnees: dict[str, dict] = {}
        if self.chemin.exists():
            self.donnees = json.loads(self.chemin.read_text(encoding="utf-8"))

    def connue(self, url: str, dossier: Path) -> bool:
        entree = self.donnees.get(url)
        # une entrée "ok" n'est valable que si le fichier existe toujours
        return entree is not None and (entree["statut"] != "ok" or (dossier / entree["chemin"]).exists())

    def enregistre(self, url: str, resultat: ImageTelechargee) -> None:
        self.donnees[url] = resultat.__dict__

    def sauvegarde(self) -> None:
        self.chemin.write_text(json.dumps(self.donnees, ensure_ascii=False, indent=1), encoding="utf-8")


def telecharge_images(df: pd.DataFrame, http: HttpClient, dossier: Path, config: dict,
                      prefixe_chemin: str = "data/images") -> tuple[pd.DataFrame, dict]:
    """Télécharge les images au statut "ok" et ajoute image_empreinte / image_chemin.

    image_chemin est relatif à la racine du projet, avec des "/" (format portable
    Windows / Linux) : ex. "data/images/6cad...b3df.png".
    """
    dossier.mkdir(parents=True, exist_ok=True)
    index = IndexImages(dossier)
    a_traiter = df.loc[df["statut_image"] == "ok", "image_url"].dropna().unique()
    nouvelles = [u for u in a_traiter if not index.connue(u, dossier)]
    logger.info("Images : %d à traiter, %d déjà dans l'index, %d à télécharger",
                len(a_traiter), len(a_traiter) - len(nouvelles), len(nouvelles))

    for i, url in enumerate(nouvelles, start=1):
        index.enregistre(url, telecharge_image(http, url, dossier, config["allowed_formats"],
                                               config["max_size_mb"]))
        if i % 100 == 0:
            logger.info("Images téléchargées : %d / %d", i, len(nouvelles))
            index.sauvegarde()          # sauvegarde régulière : une interruption ne perd rien
    index.sauvegarde()

    df = df.copy()
    resultats = df["image_url"].map(lambda u: index.donnees.get(u, {}))
    df["image_empreinte"] = resultats.map(lambda r: r.get("empreinte")).astype("string")
    df["image_chemin"] = resultats.map(
        lambda r: f"{prefixe_chemin.rstrip('/')}/{r['chemin']}" if r.get("chemin") else None).astype("string")
    # Le téléchargement peut révéler un problème apparu depuis l'extraction (lien mort, fichier corrompu)
    echecs = resultats.map(lambda r: r.get("statut")).where(lambda s: s.notna() & (s != "ok"))
    df.loc[echecs.notna(), "statut_image"] = "telechargement_" + echecs[echecs.notna()]

    statuts = pd.Series([r["statut"] for r in index.donnees.values()]).value_counts().to_dict()
    return df, {"telechargees_cette_execution": len(nouvelles), "statuts_index": statuts}


# =============================================================================
# Validation de l'image pour chaque publication
# =============================================================================
def compte_publications_par_image(df: pd.DataFrame) -> pd.Series:
    """Nombre de publications utilisant la même image.

    Clé = empreinte du fichier si les images ont été téléchargées (détecte une même image
    sous plusieurs URL), sinon l'URL.
    """
    cle = df["image_empreinte"] if "image_empreinte" in df.columns else pd.Series(pd.NA, index=df.index)
    cle = cle.fillna(df["image_url"])
    return cle.map(cle.value_counts()).where(cle.notna()).astype("Int64")


def valide_image(statut: str, largeur, hauteur, nb_publications, taille_min: int, partage_max: int) -> str | None:
    """Renvoie None si l'image est exploitable pour la publication, sinon la raison du rejet."""
    if statut != "ok":
        return statut or "url_absente"
    if pd.isna(largeur) or pd.isna(hauteur) or largeur < taille_min or hauteur < taille_min:
        return "trop_petite"
    if pd.notna(nb_publications) and nb_publications > partage_max:
        return "image_partagee"
    return None


def applique_images(df: pd.DataFrame, config: dict, journal: JournalTransformation,
                    http: HttpClient | None = None, images_dir: Path | None = None,
                    telecharger: bool = False) -> pd.DataFrame:
    """Étape images complète (téléchargement optionnel + validation), journalisée."""
    regles = config["images"]

    if telecharger:
        if http is None or images_dir is None:
            raise ValueError("Le téléchargement des images nécessite un client HTTP et un dossier")
        journal.demarre_etape()
        df, details = telecharge_images(df, http, images_dir, regles["download"],
                                        prefixe_chemin=config["paths"]["images_dir"])
        journal.enregistre("telechargement_images", len(df), len(df), details=details)

    journal.demarre_etape()
    df = df.copy()
    df["nb_publications_image"] = compte_publications_par_image(df)
    df["motif_image_invalide"] = [
        valide_image(s, l, h, n, regles["min_size_px"], regles["max_publications_per_image"])
        for s, l, h, n in zip(df["statut_image"], df["image_largeur"], df["image_hauteur"],
                              df["nb_publications_image"])
    ]
    df["motif_image_invalide"] = df["motif_image_invalide"].astype("string")
    df["image_valide"] = df["motif_image_invalide"].isna()

    journal.enregistre("validation_images", len(df), len(df), details={
        "images_valides": int(df["image_valide"].sum()),
        "motifs_rejet": df["motif_image_invalide"].value_counts().to_dict(),
        "images_valides_par_source": df.groupby("source")["image_valide"].sum().astype(int).to_dict(),
        "cle_de_partage": "empreinte" if telecharger else "url",
    })
    return df
