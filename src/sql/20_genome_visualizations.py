import sys
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

# 1. Configuration

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-25m"

root = Path(__file__).resolve().parents[2]

source = root / "results" / "sql" / dataset
destination = root / "results" / "figures" / dataset

destination.mkdir(parents=True, exist_ok=True)

BLUE = "#2563EB"
ORANGE = "#EA580C"
PURPLE = "#7C3AED"
GREEN = "#16A34A"

plt.style.use("ggplot")

generated = []

# 2. Fonctions utilitaires

def read_csv(name):
    files = sorted((source / name).glob("part-*.csv"))

    if not files:
        raise FileNotFoundError(source / name)

    return pd.concat(
        [
            pd.read_csv(
                file,
                escapechar="\\",
                keep_default_na=False,
                na_values=[""]
            )
            for file in files
        ],
        ignore_index=True
    )


def save(fig, name):
    fig.tight_layout()
    fig.savefig(
        destination / name,
        dpi=300,
        bbox_inches="tight"
    )
    plt.close(fig)

    generated.append(name)
    print("[OK]", name)


# 3. Distribution des scores

df = read_csv("genome_score_distribution")
df = df.sort_values("bin")

labels = [
    f"[{a:.1f}, {b:.1f}{']' if i == 9 else '['}"
    for i, a, b in zip(
        df["bin"],
        df["borne_inf"],
        df["borne_sup"]
    )
]

fig, ax = plt.subplots(figsize=(12, 6))

bars = ax.bar(
    labels,
    df["pourcentage"],
    color=BLUE
)

ax.bar_label(
    bars,
    labels=[f"{v:.2f}%" for v in df["pourcentage"]],
    padding=3,
    fontsize=9
)

ax.set_title(
    "Tag Genome - Distribution des scores de pertinence",
    fontweight="bold"
)

ax.set_xlabel("Intervalles de pertinence")
ax.set_ylabel("Pourcentage des scores")
ax.set_ylim(0, 75)

plt.setp(ax.get_xticklabels(), rotation=30)

save(fig, "genome_score_distribution.png")


# 4. Top 30 tags par pertinence moyenne

df = read_csv("genome_top30_tags")

df = df.sort_values(
    ["pertinence_moyenne", "tagId"],
    ascending=[True, False]
)

fig, ax = plt.subplots(figsize=(12, 12))

bars = ax.barh(
    df["tag"],
    df["pertinence_moyenne"],
    color=PURPLE
)

ax.bar_label(
    bars,
    fmt="%.3f",
    padding=3,
    fontsize=9
)

ax.set_title(
    "Top 30 tags par pertinence moyenne",
    fontweight="bold"
)

ax.set_xlabel("Pertinence moyenne")
ax.set_xlim(0, 1.05)

save(fig, "genome_top30_tags.png")


# 5. Couverture du catalogue et des evaluations

catalog = read_csv("genome_coverage").iloc[0]

ratings = read_csv("genome_ratings_coverage")

with_genome = ratings.loc[
    ratings["profil"] == "Avec Genome",
    "pourcentage_notes"
].iloc[0]

catalog_pct = float(catalog["taux_couverture"])
ratings_pct = float(with_genome)

values = [catalog_pct, ratings_pct]

fig, ax = plt.subplots(figsize=(11, 5))

labels = ["Catalogue", "Evaluations"]

for i, value in enumerate(values):

    ax.barh(
        i, value,
        color=BLUE,
        label="Avec Genome" if i == 0 else None
    )

    ax.barh(
        i, 100 - value,
        left=value,
        color=ORANGE,
        label="Sans Genome" if i == 0 else None
    )

    ax.text(
        value / 2, i,
        f"{value:.2f}%",
        color="white",
        ha="center",
        va="center",
        fontweight="bold"
    )

    if 100 - value >= 8:
        ax.text(
            value + (100 - value) / 2, i,
            f"{100 - value:.2f}%",
            color="white",
            ha="center",
            va="center",
            fontweight="bold"
        )

ax.set_yticks(range(len(labels)))
ax.set_yticklabels(labels)
ax.set_xlim(0, 100)

ax.set_title(
    "Tag Genome - Couverture du catalogue et des evaluations",
    fontweight="bold"
)

ax.set_xlabel("Pourcentage (%)")

ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.15),
          ncol=2)

save(fig, "genome_coverage_comparison.png")


# 6. Nombre de films par tag fortement pertinent

df = read_csv("genome_tag_relevance")

df = df.sort_values(
    ["films_score_09", "tagId"],
    ascending=[False, True]
).head(20)

df = df.iloc[::-1]

fig, ax = plt.subplots(figsize=(12, 9))

bars = ax.barh(
    df["tag"],
    df["films_score_09"],
    color=GREEN
)

ax.bar_label(bars, padding=3, fontsize=9)
ax.margins(x=0.15)

ax.set_title(
    "Top 20 tags fortement pertinents (score >= 0.9)",
    fontweight="bold"
)

ax.set_xlabel("Nombre de films")

save(fig, "genome_high_relevance_tags.png")


# 7. Profils de contenu des films

df = read_csv("genome_movie_top_tags")

films = {
    1: "toy_story",
    296: "pulp_fiction",
    318: "shawshank_redemption",
    2571: "matrix",
    79132: "inception"
}

for movie_id, filename in films.items():

    movie = df[df["movieId"] == movie_id].copy()

    if len(movie) != 10:
        raise ValueError(
            f"Nombre de tags inattendu : film {movie_id}"
        )

    movie = movie.sort_values(
        "rang", ascending=False
    )

    title = movie["title_clean"].iloc[0]

    fig, ax = plt.subplots(figsize=(11, 6))

    bars = ax.barh(
        movie["tag"],
        movie["relevance"],
        color=PURPLE
    )

    ax.bar_label(
        bars,
        fmt="%.5f",
        padding=4,
        fontsize=9
    )

    ax.set_xlim(0, 1.12)

    ax.set_title(
        f"{title} - Top 10 tags pertinents",
        fontweight="bold"
    )

    ax.set_xlabel("Score de pertinence")

    save(fig, f"genome_profile_{filename}.png")


# 8. Validation finale

assert len(generated) == 9

print("\n===== VISUALISATIONS TAG GENOME TERMINEES =====")
print("Nombre de nouvelles images :", len(generated))
print("Dossier :", destination)

print(
    "Nombre total de graphiques du dataset :",
    len(list(destination.glob("*.png")))
)
