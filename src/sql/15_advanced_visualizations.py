from pathlib import Path
import sys
import textwrap
import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

# ==========================================
# CONFIGURATION
# ==========================================

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

root = Path(__file__).resolve().parents[2]

input_path = root / "results" / "sql" / dataset
output_path = root / "results" / "figures" / dataset

output_path.mkdir(parents=True, exist_ok=True)

plt.style.use("ggplot")

plt.rcParams.update({
    "font.size": 11,
    "axes.titlesize": 15,
    "axes.labelsize": 12,
    "figure.facecolor": "white",
    "axes.facecolor": "#F8FAFC"
})

BLUE = "#2563EB"
ORANGE = "#EA580C"
GREEN = "#16A34A"
PURPLE = "#7C3AED"
GRAY = "#94A3B8"

generated = []

# ==========================================
# FONCTIONS UTILITAIRES
# ==========================================

def load(name):

    files = sorted(
        (input_path / name).glob("part-*.csv")
    )

    if not files:
        raise FileNotFoundError(name)

    return pd.concat(
        [
            pd.read_csv(
                f,
                escapechar="\\",
                keep_default_na=False,
                na_values=[""]
            )
            for f in files
        ],
        ignore_index=True
    )


def save(fig, name):

    destination = output_path / f"{name}.png"

    fig.tight_layout()

    fig.savefig(
        destination,
        dpi=300,
        bbox_inches="tight",
        facecolor="white"
    )

    plt.close(fig)

    generated.append(destination)

    print(f"[OK] {name}.png")


def shorten(value, length=55):

    return textwrap.shorten(
        str(value),
        width=length,
        placeholder="..."
    )


def horizontal(df, label, value, title, xlabel,
               filename, color=BLUE, fmt="%.0f",
               sort_values=True, xlim=None):

    if sort_values:
        df = df.sort_values(value, ascending=True)

    fig, ax = plt.subplots(
        figsize=(13, max(6, len(df) * 0.38 + 2))
    )

    bars = ax.barh(
        df[label].map(shorten),
        df[value],
        color=color
    )

    ax.bar_label(bars, padding=4, fmt=fmt)

    ax.set_title(title)
    ax.set_xlabel(xlabel)

    if xlim:
        ax.set_xlim(*xlim)
    else:
        ax.margins(x=0.18)

    save(fig, filename)


# ==========================================
# 1. DISTRIBUTION PAR ANNEE
# ==========================================

df = load("movie_year_distribution")
df = df.sort_values("release_year")

fig, ax = plt.subplots(figsize=(15, 6))

ax.plot(
    df["release_year"],
    df["nombre_films"],
    color=BLUE,
    linewidth=2
)

ax.fill_between(
    df["release_year"],
    df["nombre_films"],
    color=BLUE,
    alpha=0.15
)

ax.set_title("Distribution des films par annee de sortie")
ax.set_xlabel("Annee de sortie")
ax.set_ylabel("Nombre de films")

save(fig, "movie_year_distribution")

# ==========================================
# 2. DISTRIBUTION PAR DECENNIE
# ==========================================

df = load("movie_decade_distribution")
df = df.sort_values("decade")

fig, ax = plt.subplots(figsize=(13, 6))

bars = ax.bar(
    df["decade"].astype(str),
    df["nombre_films"],
    color=BLUE
)

ax.bar_label(bars, padding=3)
ax.set_title("Distribution du catalogue par decennie")
ax.set_xlabel("Decennie")
ax.set_ylabel("Nombre de films")
ax.margins(y=0.15)

save(fig, "movie_decade_distribution")

# ==========================================
# 3. DISTRIBUTION DES GENRES
# ==========================================

df = load("genre_distribution")

df = df[df["genre"] != "(no genres listed)"]

horizontal(
    df, "genre", "nombre_films",
    "Distribution des films par genre",
    "Nombre de films",
    "genre_distribution"
)

# ==========================================
# 4. NOMBRE DE GENRES PAR FILM
# ==========================================

df = load("genre_count_distribution")
df = df.sort_values("nombre_genres")

df = df.set_index("nombre_genres").reindex(
    range(int(df["nombre_genres"].max()) + 1),
    fill_value=0
).reset_index()

fig, ax = plt.subplots(figsize=(11, 6))

bars = ax.bar(
    df["nombre_genres"].astype(str),
    df["nombre_films"],
    color=PURPLE
)

ax.bar_label(bars, padding=3)
ax.set_title("Nombre de genres par film")
ax.set_xlabel("Nombre de genres")
ax.set_ylabel("Nombre de films")
ax.margins(y=0.15)

save(fig, "genre_count_distribution")

# ==========================================
# 5. FILMS MULTI-GENRES
# ==========================================

df = load("genre_multilabel_statistics").iloc[0]

fig, ax = plt.subplots(figsize=(9, 7))

ax.pie(
    [
        df["films_multi_genres"],
        df["films_mono_genre"],
        df["films_sans_genre"]
    ],
    labels=[
        "Multi-genres",
        "Mono-genre",
        "Sans genre"
    ],
    colors=[BLUE, ORANGE, GRAY],
    autopct="%1.2f%%",
    startangle=90,
    wedgeprops={"width": 0.45, "edgecolor": "white"}
)

ax.set_title("Films mono-genre et multi-genres")

save(fig, "genre_multilabel")

# ==========================================
# 6. COUVERTURE DU CLASSEMENT PAR GENRE
# ==========================================

df = load("genre_ranking_coverage")

horizontal(
    df, "genre", "taux_eligibilite",
    "Couverture du classement par genre",
    "Films eligibles (%)",
    "genre_ranking_coverage",
    ORANGE, "%.2f%%"
)

# ==========================================
# 7. MEILLEUR FILM PAR GENRE
# ==========================================

df = load("genre_best_movies")

df["label"] = (
    df["genre"] + " : " + df["title_clean"]
)

horizontal(
    df, "label", "note_moyenne",
    "Meilleur film de chaque genre",
    "Note moyenne sur 5",
    "genre_best_movies",
    GREEN, "%.4f",
    xlim=(0, 5)
)

# ==========================================
# 8. COUVERTURE PAR DECENNIE
# ==========================================

df = load("decade_ranking_coverage")
df = df.sort_values("decade")

fig, ax = plt.subplots(figsize=(13, 6))

bars = ax.bar(
    df["decade"].astype(str),
    df["films_eligibles"],
    color=ORANGE
)

ax.bar_label(bars, padding=3)
ax.set_title("Films eligibles par decennie")
ax.set_xlabel("Decennie")
ax.set_ylabel("Nombre de films")
ax.margins(y=0.15)

save(fig, "decade_ranking_coverage")

# ==========================================
# 9. MEILLEUR FILM PAR DECENNIE
# ==========================================

df = load("decade_best_movies")
df = df.sort_values("decade", ascending=False)

df["label"] = (
    df["decade"].astype(str)
    + " : " + df["title_clean"]
)

horizontal(
    df, "label", "note_moyenne",
    "Meilleur film de chaque decennie eligible",
    "Note moyenne sur 5",
    "decade_best_movies",
    GREEN, "%.4f",
    sort_values=False,
    xlim=(0, 5)
)

# ==========================================
# 10. COMPARAISON DES MOYENNES
# ==========================================

df = load("decade_ranking_statistics")
df = df.sort_values("decade")

fig, ax = plt.subplots(figsize=(13, 6))

ax.plot(
    df["decade"].astype(str),
    df["moyenne_par_film"],
    marker="o",
    color=BLUE,
    label="Moyenne par film"
)

ax.plot(
    df["decade"].astype(str),
    df["moyenne_ponderee_votes"],
    marker="s",
    color=ORANGE,
    label="Moyenne ponderee par les votes"
)

ax.set_ylim(0, 5)
ax.set_title("Comparaison des notes par decennie")
ax.set_xlabel("Decennie de sortie")
ax.set_ylabel("Note moyenne sur 5")
ax.legend()

save(fig, "decade_rating_comparison")

# ==========================================
# 11. TOTAL DES VOTES PAR DECENNIE
# ==========================================

fig, ax = plt.subplots(figsize=(13, 6))

bars = ax.bar(
    df["decade"].astype(str),
    df["total_votes"],
    color=PURPLE
)

ax.bar_label(bars, padding=3)

ax.set_title("Nombre de votes par decennie de sortie")
ax.set_xlabel("Decennie")
ax.set_ylabel("Nombre de votes")
ax.margins(y=0.15)

save(fig, "decade_total_votes")

# ==========================================
# 12. TOP 30 TAGS
# ==========================================

df = load("tag_top30")

horizontal(
    df, "tag_normalise", "occurrences",
    "Top 30 des tags les plus utilises",
    "Nombre d'occurrences",
    "tag_top30",
    PURPLE
)

# ==========================================
# 13. TOP 20 FILMS ANNOTES
# ==========================================

df = load("tag_top20_movies")

horizontal(
    df, "title_clean", "nombre_tags",
    "Top 20 des films les plus annotes",
    "Nombre de tags",
    "tag_top20_movies",
    BLUE
)

# ==========================================
# 14. COUVERTURE DES TAGS
# ==========================================

df = load("tag_coverage").iloc[0]

fig, ax = plt.subplots(figsize=(9, 7))

ax.pie(
    [
        df["films_avec_tags"],
        df["films_sans_tags"]
    ],
    labels=["Avec tags", "Sans tags"],
    colors=[BLUE, GRAY],
    autopct="%1.2f%%",
    startangle=90,
    wedgeprops={"width": 0.45, "edgecolor": "white"}
)

ax.set_title("Couverture du catalogue par les tags")

save(fig, "tag_coverage")

# ==========================================
# 15. UTILISATEURS ACTIFS EN TAGS
# ==========================================

df = load("tag_user_activity")

df = df.sort_values(
    "nombre_tags", ascending=False
).head(10).copy()

df["utilisateur"] = (
    "User " + df["userId"].astype(str)
)

horizontal(
    df, "utilisateur", "nombre_tags",
    "Top 10 des utilisateurs les plus actifs en tags",
    "Nombre d'annotations",
    "tag_user_activity",
    ORANGE
)

# ==========================================
# 16. TOP 5 TAGS PAR GENRE
# ==========================================

df = load("tag_top5_by_genre")

genres = sorted(df["genre"].unique())

counts = df.pivot(
    index="genre",
    columns="rang",
    values="occurrences"
).reindex(
    index=genres,
    columns=range(1, 6)
).fillna(0)

tags = df.pivot(
    index="genre",
    columns="rang",
    values="tag_normalise"
).reindex(
    index=genres,
    columns=range(1, 6)
).fillna("")

fig, ax = plt.subplots(
    figsize=(18, max(9, len(genres) * 0.65))
)

im = ax.imshow(
    counts.values,
    cmap="Blues",
    aspect="auto"
)

maximum = counts.values.max()

for i in range(len(genres)):
    for j in range(5):

        value = counts.iloc[i, j]
        tag = tags.iloc[i, j]

        label = (
            f"{shorten(tag, 26)}\n({int(value)})"
            if value > 0 else "-"
        )

        ax.text(
            j, i, label,
            ha="center",
            va="center",
            fontsize=9,
            color=(
                "white" if value > maximum / 2
                else "black"
            )
        )

ax.set_xticks(range(5))
ax.set_xticklabels(
    ["Top 1", "Top 2", "Top 3", "Top 4", "Top 5"]
)

ax.set_yticks(range(len(genres)))
ax.set_yticklabels(genres)

ax.set_title("Les cinq tags les plus frequents par genre")

fig.colorbar(
    im,
    ax=ax,
    label="Nombre d'occurrences"
)

save(fig, "tag_top5_by_genre")

# ==========================================
# BILAN FINAL
# ==========================================

print("\n===== VISUALISATIONS AVANCEES TERMINEES =====")

print("Nouvelles images generees :", len(generated))
print("Total PNG dans le dossier :", len(list(output_path.glob("*.png"))))
print("Dossier :", output_path)

assert len(generated) == 16

