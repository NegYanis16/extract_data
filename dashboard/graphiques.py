"""Graphiques Plotly du tableau de bord KPI : un style commun, sobre et lisible.

Règles de lisibilité appliquées (public non technique) :
- 1 graphique = 1 question, posée en titre ; une phrase d'explication l'accompagne dans la page ;
- une seule couleur quand il n'y a qu'une série (pas de couleur « décorative ») ;
- les couleurs d'ÉTAT (vert / orange / rouge) sont réservées à l'état : jamais pour une série,
  et toujours accompagnées d'un libellé (jamais la couleur seule, pour les daltoniens) ;
- traits fins, quadrillage discret, un seul axe vertical par graphique ;
- les seuils sont tracés en fins traits horizontaux, nommés en clair.

Palette : palette de référence validée pour les daltonismes (2 premières couleurs catégorielles
et couleurs d'état). Chaque graphique a son tableau de données (« Voir les données ») : la valeur
n'est jamais accessible uniquement par la couleur ou le survol.
"""

import plotly.graph_objects as go

# --- Couleurs (palette de référence, thème clair)
SERIE_1 = "#257de0"          # bleu : série principale
SERIE_2 = "#f47230"          # orange : seconde série (toujours avec légende)
GRIS = "#c2c2c2"             # contexte, données moins importantes
ETAT = {"ok": "#0aac23", "attention": "#fbb315", "alerte": "#dc3c3d", "inconnu": "#9c9c9c"}
ENCRE, ENCRE_2 = "#191919", "#666666"
GRILLE, AXE = "#e7e7e7", "#c2c2c2"
POLICE = 'system-ui, -apple-system, "Segoe UI", sans-serif'

LIBELLE_ETAT = {"ok": "Bon", "attention": "À surveiller", "alerte": "Action requise", "inconnu": "Pas de mesure"}
ICONE_ETAT = {"ok": "🟢", "attention": "🟠", "alerte": "🔴", "inconnu": "⚪"}


def nombre(valeur, decimales: int = 1) -> str:
    """Nombre au format français : 12 345,6 (espace pour les milliers, virgule décimale)."""
    if valeur is None:
        return "—"
    if float(valeur).is_integer():
        decimales = 0
    texte = f"{valeur:,.{decimales}f}"
    return texte.replace(",", " ").replace(".", ",")


def _style(fig: go.Figure, titre: str, unite: str = "", hauteur: int = 320) -> go.Figure:
    """Mise en forme commune : titre-question, fond blanc, quadrillage fin, survol unifié."""
    fig.update_layout(
        title={"text": titre, "font": {"size": 15, "color": ENCRE}, "x": 0, "xanchor": "left",
               "y": 1, "yref": "container", "yanchor": "top", "pad": {"t": 8}},
        font={"family": POLICE, "color": ENCRE_2, "size": 12},
        paper_bgcolor="#ffffff", plot_bgcolor="#ffffff", height=hauteur,
        margin={"l": 10, "r": 30, "t": 70, "b": 10},
        legend={"orientation": "h", "y": 1.01, "yanchor": "bottom", "x": 0, "xanchor": "left", "title": None},
        hoverlabel={"font": {"family": POLICE}},
        separators=", ",                                     # virgule décimale, espace des milliers
    )
    fig.update_xaxes(showgrid=False, linecolor=AXE, ticks="")
    fig.update_yaxes(gridcolor=GRILLE, zeroline=False, linecolor=AXE, ticksuffix=f" {unite}" if unite else "",
                     rangemode="tozero")
    return fig


def _ligne_seuil(fig: go.Figure, valeur: float, etat: str, texte: str, dessus: bool = True) -> None:
    """Seuil d'orange ou de rouge : trait fin plein, nommé à son extrémité (pas seulement coloré).

    dessus : libellé au-dessus du trait (sinon en dessous), pour l'écarter de l'autre seuil.
    """
    options = dict(line_color=ETAT[etat], line_width=1, opacity=0.9, annotation_text=texte,
                   annotation_font={"size": 11, "color": ENCRE_2})
    fig.add_hline(y=valeur, annotation_position="top left" if dessus else "bottom left", **options)


def courbe_kpi(libelles_runs: list, valeurs: list, definition: dict) -> go.Figure:
    """Évolution d'un KPI au fil des runs, avec ses seuils d'attention et d'alerte.

    Axe horizontal = les runs dans l'ordre (un point par run), pas un calendrier : des runs
    rapprochés resteraient sinon collés les uns aux autres.
    """
    unite = definition["unite"]
    dates = libelles_runs
    fig = go.Figure(go.Scatter(
        x=dates, y=valeurs, mode="lines+markers", name=definition["libelle"],
        line={"color": SERIE_1, "width": 2}, marker={"size": 8, "color": SERIE_1, "line": {"color": "#fff", "width": 2}},
        customdata=libelles_runs, connectgaps=True,
        hovertemplate=f"%{{customdata}}<br><b>%{{y:,.1f}} {unite}</b><extra></extra>",
    ))
    # Étiquette directe sur la dernière valeur seulement (pas un nombre sur chaque point)
    mesures = [(d, v) for d, v in zip(dates, valeurs) if v is not None]
    if mesures:
        fig.add_annotation(x=mesures[-1][0], y=mesures[-1][1], text=f"<b>{nombre(mesures[-1][1])} {unite}</b>",
                           showarrow=False, yshift=16, font={"color": ENCRE, "size": 12})
    comparaison = "<" if definition["sens"] == "min" else ">"
    # Sens « min » : le seuil rouge est SOUS le seuil orange ; sens « max » : il est au-dessus
    rouge_en_haut = definition["sens"] == "max"
    _ligne_seuil(fig, definition["attention"], "attention", f"à surveiller {comparaison} {nombre(definition['attention'])}",
                 dessus=not rouge_en_haut)
    if definition["alerte"] != definition["attention"]:
        _ligne_seuil(fig, definition["alerte"], "alerte", f"alerte {comparaison} {nombre(definition['alerte'])}",
                     dessus=rouge_en_haut)
    fig = _style(fig, definition["question"], unite, hauteur=300)
    fig.update_layout(showlegend=False)
    fig.update_xaxes(type="category", tickangle=0, tickfont={"size": 10})
    if definition["sens"] == "max":
        # Toujours voir la valeur ET le seuil d'alerte, même s'ils sont très éloignés
        plafond = max([v for v in valeurs if v is not None] + [definition["alerte"]]) * 1.15
        fig.update_yaxes(range=[0, plafond])
    return fig


def barres(categories: list, valeurs: list, titre: str, unite: str = "", couleur: str = SERIE_1,
           hauteur: int | None = None, trier: bool = True, decimales: int = 1) -> go.Figure:
    """Barres horizontales d'une seule couleur, de la plus grande à la plus petite (lecture facile)."""
    paires = list(zip(categories, valeurs))
    if trier:
        paires.sort(key=lambda p: (p[1] is None, -(p[1] or 0)))
    paires.reverse()                                       # Plotly dessine de bas en haut
    cats, vals = [p[0] for p in paires], [p[1] for p in paires]
    fig = go.Figure(go.Bar(
        x=vals, y=cats, orientation="h", marker={"color": couleur, "cornerradius": 4},
        text=[f"{nombre(v, decimales)} {unite}".strip() for v in vals], textposition="outside", cliponaxis=False,
        textfont={"color": ENCRE},
        hovertemplate=f"%{{y}} : <b>%{{x:,.{decimales}f}} {unite}</b><extra></extra>",
    ))
    fig = _style(fig, titre, hauteur=hauteur or max(200, 80 + 34 * len(cats)))
    # Marge à droite : l'étiquette de la plus grande barre ne doit jamais être coupée
    fig.update_xaxes(showgrid=False, showticklabels=False, range=[0, max(v or 0 for v in vals) * 1.3 or 1])
    fig.update_yaxes(gridcolor="rgba(0,0,0,0)", ticksuffix="  ")
    fig.update_layout(bargap=0.35)
    return fig


def barres_runs(libelles: list, durees: list, statuts: list, seuil_attention: float, seuil_alerte: float) -> go.Figure:
    """Durée de chaque run, colorée par son ÉTAT (réussi / échec), avec légende nommée."""
    fig = go.Figure()
    for statut, etat, nom in (("succes", "ok", "✓ Réussi"), ("echec", "alerte", "✗ Échec"),
                              ("en_cours", "inconnu", "… En cours")):
        indices = [i for i, s in enumerate(statuts) if s == statut]
        if not indices:
            continue
        fig.add_trace(go.Bar(
            x=[libelles[i] for i in indices], y=[durees[i] for i in indices], name=nom,
            marker={"color": ETAT[etat], "cornerradius": 4},
            hovertemplate="%{x}<br>" + nom + " : <b>%{y:,.1f} min</b><extra></extra>",
        ))
    _ligne_seuil(fig, seuil_attention, "attention", f"à surveiller > {nombre(seuil_attention)} min", dessus=False)
    _ligne_seuil(fig, seuil_alerte, "alerte", f"alerte > {nombre(seuil_alerte)} min")
    fig = _style(fig, "Combien de temps a duré chaque run ?", "min", hauteur=340)
    fig.update_xaxes(categoryorder="array", categoryarray=libelles)
    fig.update_layout(bargap=0.45, barmode="overlay")
    return fig


def barres_duree_cpu(taches: list, durees: list, cpu: list) -> go.Figure:
    """Pour chaque tâche : temps écoulé (bleu) et temps de calcul réel (orange), même unité, un seul axe."""
    fig = go.Figure()
    for nom, valeurs, couleur in (("Temps écoulé", durees, SERIE_1), ("Temps de calcul (CPU)", cpu, SERIE_2)):
        fig.add_trace(go.Bar(
            x=valeurs, y=taches, orientation="h", name=nom, marker={"color": couleur, "cornerradius": 4},
            hovertemplate="%{y}<br>" + nom + " : <b>%{x:,.1f} s</b><extra></extra>",
        ))
    fig = _style(fig, "Où passe le temps : calcul ou attente du réseau ?", hauteur=60 + 46 * len(taches))
    fig.update_xaxes(showgrid=True, gridcolor=GRILLE, ticksuffix=" s")
    fig.update_yaxes(gridcolor="rgba(0,0,0,0)", autorange="reversed", ticksuffix="  ")
    fig.update_layout(barmode="group", bargap=0.3, bargroupgap=0.08)
    return fig


def entonnoir(etapes: list, valeurs: list) -> go.Figure:
    """Du brut au jeu d'entraînement : chaque étape garde une part des données (une seule couleur)."""
    premier = valeurs[0] or 1
    fig = go.Figure(go.Bar(
        x=valeurs, y=etapes, orientation="h", marker={"color": SERIE_1, "cornerradius": 4},
        text=[f"{nombre(v)}  ({nombre(100 * v / premier)} %)" for v in valeurs], textposition="outside",
        cliponaxis=False, textfont={"color": ENCRE},
        hovertemplate="%{y} : <b>%{x:,} lignes</b><extra></extra>",
    ))
    fig = _style(fig, "Que deviennent les données collectées ?", hauteur=60 + 44 * len(etapes))
    fig.update_xaxes(showgrid=False, showticklabels=False, range=[0, premier * 1.35])
    fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)", ticksuffix="  ")
    fig.update_layout(bargap=0.35)
    return fig
