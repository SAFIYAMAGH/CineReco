from pathlib import Path
import sys
import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

# ==========================================
# 1. CONFIGURATION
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
RED = "#DC2626"
PURPLE = "#7C3AED"

generated = []

# ==========================================
# 2. FONCTIONS UTILITAIRES
# ==========================================

def load_result(name):

    files = sorted(
        (input_path / name).glob("part-*.csv")
    )

    if not files:
        raise FileNotFoundError(
            f"Resultat introuvable : {name}"
        )

    return pd.concat(
        [pd.read_csv(file) for file in files],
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

    print(f"[OK] {destination.name}")


# ==========================================
# 3. DISTRIBUTION DES NOTES
# ==========================================

df = load_result("rating_distribution")
df = df.sort_values("rating")

fig, ax = plt.subplots(figsize=(10, 6))

bars = ax.bar(
    df["rating"].astype(str),
    df["nombre_notes"],
    color=BLUE
)

ax.bar_label(bars, padding=3, fontsize=9)

ax.set_title("Distribution des notes MovieLens")
ax.set_xlabel("Note sur 5")
ax.set_ylabel("Nombre de votes")
ax.margins(y=0.15)

save(fig, "rating_distribution")


# ==========================================
# 4. CATEGORIES DES NOTES
# ==========================================

df = load_result("rating_categories")

colors = {
    "Positive": GREEN,
    "Intermediaire": ORANGE,
    "Negative": RED
}

fig, ax = plt.subplots(figsize=(8, 7))

ax.pie(
    df["nombre_notes"],
    labels=df["categorie"],
    colors=[colors[c] for c in df["categorie"]],
    autopct="%1.2f%%",
    startangle=90,
    wedgeprops={"width": 0.45, "edgecolor": "white"}
)

ax.set_title("Repartition des categories de notes")

save(fig, "rating_categories")


# ==========================================
# 5. TOP 20 FILMS POPULAIRES
# ==========================================

df = load_result("popularity_top20")
df = df.sort_values("rang")

fig, ax = plt.subplots(figsize=(14, 10))

bars = ax.barh(
    df["title"],
    df["nombre_notes"],
    color=ORANGE
)

ax.invert_yaxis()
ax.bar_label(bars, padding=3)

ax.set_title("Top 20 des films les plus populaires")
ax.set_xlabel("Nombre de votes")
ax.margins(x=0.15)

save(fig, "popularity_top20")


# ==========================================
# 6. COURBE LONG TAIL
# ==========================================

df = load_result("popularity_long_tail")
df = df.sort_values("rang")

fig, ax = plt.subplots(figsize=(11, 6))

ax.plot(
    df["rang"],
    df["nombre_notes"],
    color=ORANGE,
    linewidth=2
)

ax.fill_between(
    df["rang"],
    df["nombre_notes"],
    alpha=0.15,
    color=ORANGE
)

ax.set_title("Longue traine de popularite")
ax.set_xlabel("Rang du film")
ax.set_ylabel("Nombre de votes")

save(fig, "popularity_long_tail")


# ==========================================
# 7. CONCENTRATION DES VOTES
# ==========================================

x = [0] + df["pourcentage_films_cumules"].tolist()
y = [0] + df["pourcentage_notes_cumulees"].tolist()

fig, ax = plt.subplots(figsize=(9, 7))

ax.plot(
    x, y,
    color=BLUE,
    linewidth=2.5,
    label="Concentration observee"
)

ax.plot(
    [0, 100],
    [0, 100],
    linestyle="--",
    color="gray",
    label="Repartition uniforme"
)

ax.fill_between(
    x, x, y,
    color=BLUE,
    alpha=0.12
)

ax.set_title("Concentration cumulative des votes")
ax.set_xlabel("Pourcentage des films les plus populaires")
ax.set_ylabel("Pourcentage cumule des votes")
ax.set_xlim(0, 100)
ax.set_ylim(0, 100)
ax.legend()

save(fig, "popularity_concentration")


# ==========================================
# 8. GROUPES DE POPULARITE
# ==========================================

df = load_result("popularity_groups")
df = df.sort_values("categorie_id")

fig, ax = plt.subplots(figsize=(12, 6))

df.set_index("categorie")[
    ["pourcentage_films", "pourcentage_notes"]
].plot(
    kind="bar",
    ax=ax,
    color=[BLUE, ORANGE]
)

ax.set_title("Repartition des films et des votes")
ax.set_xlabel("Categorie de popularite")
ax.set_ylabel("Pourcentage (%)")
ax.tick_params(axis="x", rotation=20)
ax.legend(["Part des films", "Part des votes"])

save(fig, "popularity_groups")


# ==========================================
# 9. DISTRIBUTION DES BIAIS UTILISATEURS
# ==========================================

df = load_result("user_bias_details")

fig, ax = plt.subplots(figsize=(10, 6))

ax.hist(
    df["biais_simple"].dropna(),
    bins=30,
    alpha=0.55,
    color=BLUE,
    label="Biais simple"
)

ax.hist(
    df["biais_ajuste"].dropna(),
    bins=30,
    alpha=0.55,
    color=ORANGE,
    label="Biais ajuste"
)

ax.axvline(0, color="black", linestyle="--")
ax.axvline(-0.5, color=RED, linestyle=":")
ax.axvline(0.5, color=GREEN, linestyle=":")

ax.set_title("Distribution des biais utilisateurs")
ax.set_xlabel("Valeur du biais")
ax.set_ylabel("Nombre d'utilisateurs")
ax.legend()

save(fig, "user_bias_distribution")


# ==========================================
# 10. COMPARAISON DES PROFILS
# ==========================================

simple = load_result("user_profiles_simple")
adjusted = load_result("user_profiles_adjusted")

profiles = [
    "Indulgent",
    "Neutre",
    "Severe",
    "Historique insuffisant"
]

comparison = pd.DataFrame({
    "Biais simple":
        simple.set_index("profil")["nombre_utilisateurs"],
    "Biais ajuste":
        adjusted.set_index("profil")["nombre_utilisateurs"]
})

comparison = comparison.reindex(profiles).fillna(0)

fig, ax = plt.subplots(figsize=(11, 6))

comparison.plot(
    kind="bar",
    ax=ax,
    color=[BLUE, ORANGE]
)

for container in ax.containers:
    ax.bar_label(container, padding=3, fmt="%.0f")

ax.set_title("Comparaison des profils utilisateurs")
ax.set_xlabel("Profil")
ax.set_ylabel("Nombre d'utilisateurs")
ax.tick_params(axis="x", rotation=15)
ax.margins(y=0.15)

save(fig, "user_bias_comparison")


# ==========================================
# 11. MATRICE DE TRANSITION
# ==========================================

df = load_result("user_bias_comparison")

matrix = df.pivot(
    index="profil_simple",
    columns="profil_ajuste",
    values="nombre_utilisateurs"
)

matrix = matrix.reindex(
    index=profiles,
    columns=profiles
).fillna(0).astype(int)

fig, ax = plt.subplots(figsize=(10, 7))

image = ax.imshow(matrix.values, cmap="Blues")

ax.set_xticks(range(len(profiles)))
ax.set_xticklabels(profiles, rotation=20)

ax.set_yticks(range(len(profiles)))
ax.set_yticklabels(profiles)

maximum = matrix.values.max()

for i in range(len(profiles)):
    for j in range(len(profiles)):

        value = matrix.iloc[i, j]

        ax.text(
            j, i, value,
            ha="center",
            va="center",
            color="white" if value > maximum / 2 else "black"
        )

ax.set_title("Matrice de transition des profils")
ax.set_xlabel("Profil ajuste")
ax.set_ylabel("Profil simple")

fig.colorbar(image, ax=ax)

save(fig, "user_bias_heatmap")


# ==========================================
# 12. EVOLUTION ANNUELLE
# ==========================================

annual = load_result("temporal_annual")
annual = annual.sort_values("annee")

fig, ax = plt.subplots(figsize=(13, 6))

ax.plot(
    annual["annee"],
    annual["nombre_notes"],
    color=BLUE,
    marker="o",
    linewidth=2
)

ax.set_title("Evolution annuelle des evaluations")
ax.set_xlabel("Annee")
ax.set_ylabel("Nombre de notes")
ax.set_xticks(annual["annee"])
ax.tick_params(axis="x", rotation=45)

save(fig, "temporal_annual")


# ==========================================
# 13. EVOLUTION MENSUELLE
# ==========================================

monthly = load_result("temporal_monthly")

monthly["periode"] = pd.to_datetime(
    monthly["periode"],
    format="%Y-%m"
)

monthly = monthly.sort_values("periode")

months = pd.date_range(
    monthly["periode"].min(),
    monthly["periode"].max(),
    freq="MS"
)

monthly = monthly.set_index("periode").reindex(months)

monthly["nombre_notes"] = (
    monthly["nombre_notes"].fillna(0)
)

fig, ax = plt.subplots(figsize=(15, 6))

ax.plot(
    monthly.index,
    monthly["nombre_notes"],
    color=PURPLE,
    linewidth=1.5
)

ax.set_title("Evolution mensuelle des evaluations")
ax.set_xlabel("Periode")
ax.set_ylabel("Nombre de notes")

save(fig, "temporal_monthly")


# ==========================================
# 14. VARIATIONS ANNUELLES
# ==========================================

df = load_result("temporal_growth")

df["variation_pct"] = pd.to_numeric(
    df["variation_pct"],
    errors="coerce"
)

df = df.dropna(subset=["variation_pct"])
df = df.sort_values("annee")

fig, ax = plt.subplots(figsize=(13, 6))

ax.bar(
    df["annee"],
    df["variation_pct"],
    color=[
        GREEN if v >= 0 else RED
        for v in df["variation_pct"]
    ]
)

ax.axhline(0, color="black", linewidth=1)

ax.set_title("Variation annuelle du nombre de notes")
ax.set_xlabel("Annee")
ax.set_ylabel("Variation (%)")
ax.set_xticks(df["annee"])
ax.tick_params(axis="x", rotation=45)

save(fig, "temporal_growth")


# ==========================================
# 15. UTILISATEURS ACTIFS
# ==========================================

fig, ax = plt.subplots(figsize=(13, 6))

ax.plot(
    annual["annee"],
    annual["utilisateurs_actifs"],
    color=BLUE,
    marker="o",
    label="Utilisateurs actifs"
)

ax.plot(
    annual["annee"],
    annual["nouveaux_utilisateurs"],
    color=ORANGE,
    marker="s",
    label="Premiere activite observee"
)

ax.set_title("Evolution des utilisateurs actifs")
ax.set_xlabel("Annee")
ax.set_ylabel("Nombre d'utilisateurs")
ax.set_xticks(annual["annee"])
ax.tick_params(axis="x", rotation=45)
ax.legend()

save(fig, "temporal_active_users")


# ==========================================
# 16. EVOLUTION DE LA NOTE MOYENNE
# ==========================================

fig, ax = plt.subplots(figsize=(13, 6))

ax.plot(
    annual["annee"],
    annual["note_moyenne"],
    color=PURPLE,
    marker="o"
)

ax.set_title("Evolution annuelle de la note moyenne")
ax.set_xlabel("Annee")
ax.set_ylabel("Note moyenne sur 5")
ax.set_ylim(0, 5)
ax.set_xticks(annual["annee"])
ax.tick_params(axis="x", rotation=45)

save(fig, "temporal_average_rating")


# ==========================================
# 17. BILAN FINAL
# ==========================================

print("\n===== GENERATION DES IMAGES TERMINEE =====")

print("Nombre d'images generees :", len(generated))
print("Dossier :", output_path)
