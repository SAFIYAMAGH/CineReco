from pathlib import Path
import sys
import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import matplotlib.dates as mdates

dataset = sys.argv[1] if len(sys.argv) > 1 else "ml-latest-small"

root = Path(__file__).resolve().parents[2]

input_path = root / "results" / "sql" / dataset
output_path = root / "results" / "figures" / dataset

output_path.mkdir(parents=True, exist_ok=True)

plt.style.use("ggplot")

plt.rcParams.update({
    "font.size": 11,
    "axes.titlesize": 15,
    "figure.facecolor": "white",
    "axes.facecolor": "#F8FAFC"
})

BLUE = "#2563EB"
ORANGE = "#EA580C"
GREEN = "#16A34A"
RED = "#DC2626"
PURPLE = "#7C3AED"

generated = []

def load(name):

    files = sorted(
        (input_path / name).glob("part-*.csv")
    )

    if not files:
        raise FileNotFoundError(name)

    return pd.concat(
        [pd.read_csv(f) for f in files],
        ignore_index=True
    )


def save(fig, name):

    fig.tight_layout()

    fig.savefig(
        output_path / f"{name}.png",
        dpi=300,
        bbox_inches="tight",
        facecolor="white"
    )

    plt.close(fig)
    generated.append(name)

    print(f"[OK] {name}.png")


# ==========================================
# 1. DISTRIBUTION TRAIN VALIDATION TEST
# ==========================================

order = ["train", "validation", "test"]

summary = load("split_statistics")

summary = summary.set_index(
    "ensemble"
).loc[order].reset_index()

colors = [BLUE, ORANGE, GREEN]

fig, ax = plt.subplots(figsize=(10, 8))

ax.pie(
    summary["nombre_notes"],
    labels=["Train", "Validation", "Test"],
    colors=colors,
    autopct="%1.2f%%",
    startangle=90,
    wedgeprops={
        "width": 0.45,
        "edgecolor": "white"
    }
)

total = summary["nombre_notes"].sum()

ax.text(
    0, 0.05,
    f"{total:,}".replace(",", " "),
    ha="center",
    va="center",
    fontsize=25,
    fontweight="bold"
)

ax.text(
    0, -0.15,
    "Evaluations",
    ha="center",
    va="center"
)

ax.set_title("Decoupage chronologique des evaluations")

save(fig, "split_distribution")


# ==========================================
# 2. CHRONOLOGIE DES ENSEMBLES
# ==========================================

fig, ax = plt.subplots(figsize=(14, 6))

for i, row in summary.iterrows():

    start = pd.to_datetime(row["date_debut"])
    end = pd.to_datetime(row["date_fin"])

    start_num = mdates.date2num(start)
    end_num = mdates.date2num(end)

    ax.barh(
        i,
        end_num - start_num,
        left=start_num,
        height=0.5,
        color=colors[i]
    )

    ax.text(
        (start_num + end_num) / 2,
        i,
        f'{row["pourcentage"]:.2f}%',
        ha="center",
        va="center",
        color="white",
        fontweight="bold"
    )

ax.set_yticks(range(3))

ax.set_yticklabels(
    ["Train", "Validation", "Test"]
)

ax.invert_yaxis()

ax.xaxis.set_major_locator(
    mdates.YearLocator(2)
)

ax.xaxis.set_major_formatter(
    mdates.DateFormatter("%Y")
)

ax.set_title("Chronologie Train / Validation / Test")
ax.set_xlabel("Periode des evaluations (UTC)")

save(fig, "split_timeline")


# ==========================================
# 3. ANALYSE DU COLD START
# ==========================================

cold = load("split_cold_start")

profiles = [
    "Warm Start",
    "Nouveau film",
    "Nouvel utilisateur",
    "Nouvel utilisateur et nouveau film"
]

comparison = cold.pivot(
    index="ensemble",
    columns="profil",
    values="pourcentage"
).reindex(
    index=["validation", "test"],
    columns=profiles
).fillna(0)

fig, ax = plt.subplots(figsize=(13, 6))

comparison.plot(
    kind="barh",
    stacked=True,
    color=[GREEN, ORANGE, RED, PURPLE],
    ax=ax
)

for container in ax.containers:

    labels = [
        f"{bar.get_width():.2f}%"
        if bar.get_width() >= 5
        else ""
        for bar in container
    ]

    ax.bar_label(
        container,
        labels=labels,
        label_type="center",
        color="white",
        fontweight="bold"
    )

ax.set_xlim(0, 100)
ax.set_ylabel("")
ax.set_xlabel("Pourcentage des evaluations")
ax.set_title("Analyse du Cold Start par rapport a Train")

ax.legend(
    loc="upper center",
    bbox_to_anchor=(0.5, -0.18),
    ncol=2
)

save(fig, "split_cold_start")


# ==========================================
# BILAN
# ==========================================

assert len(generated) == 3

print("\n===== VISUALISATIONS DU SPLIT TERMINEES =====")
print("Nouvelles images :", len(generated))
print("Total PNG :", len(list(output_path.glob("*.png"))))
print("Dossier :", output_path)

