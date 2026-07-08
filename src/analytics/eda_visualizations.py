# Databricks notebook source
# MAGIC %md
# MAGIC # Customer Segmentation — Data Scientist EDA & Visualizations
# MAGIC **Notebook 06** | Run after `ml_pipeline.py` and `batch_inference.py` complete.
# MAGIC
# MAGIC Produces 9 interactive visualizations from the Gold layer:
# MAGIC 1. 2D Scatter Plot — customers coloured by segment
# MAGIC 2. Cluster Size Bar Chart
# MAGIC 3. Elbow Chart (Inertia vs K)
# MAGIC 4. Silhouette Score vs K
# MAGIC 5. Per-Member Silhouette Chart (per-cluster sorted bars)
# MAGIC 6. Feature Profile Box Plots (all RFM features per segment)
# MAGIC 7. Centroid Radar / Spider Chart (per-segment averages)
# MAGIC 8. Promo Usage Stacked Bar Chart
# MAGIC 9. Loyalty Tier Distribution Mosaic Plot

# %%
import sys
import os
import warnings
import math
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib
import matplotlib.pyplot as plt
import matplotlib.cm as cm
import matplotlib.colors
import matplotlib.patches as mpatches
import seaborn as sns

warnings.filterwarnings("ignore")

# ── Optional: statsmodels for mosaic plot ─────────────────────────────
try:
    from statsmodels.graphics.mosaicplot import mosaic as sm_mosaic
    HAS_STATSMODELS = True
except ImportError:
    HAS_STATSMODELS = False
    print("[WARN] statsmodels not installed — Chart 9 (mosaic) will be skipped.")

# ── Sklearn for silhouette computation ────────────────────────────────
try:
    from sklearn.metrics import silhouette_score, silhouette_samples
    from sklearn.cluster import KMeans
    from sklearn.preprocessing import StandardScaler
    HAS_SKLEARN = True
except ImportError:
    HAS_SKLEARN = False
    print("[WARN] scikit-learn not installed — Charts 3,4,5 will be skipped.")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# %%
# ── Bootstrap config ──────────────────────────────────────────────────
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
try:
    from src.shared.utils.config_loader import load_config
    cfg = load_config()
    catalog = cfg["pipeline"]["catalog"]
    gold    = cfg["pipeline"]["gold_schema"]
except Exception:
    # Fallback when run as a plain Databricks notebook
    catalog = "cs_dev"
    gold    = "gold"

print(f"EDA Visualizations — Catalog: {catalog}.{gold}")

spark = SparkSession.builder.getOrCreate()

# ── Segment colour palette ────────────────────────────────────────────
PALETTE = [
    "#6C63FF", "#FF6584", "#43CFAF", "#F7B731",
    "#A8EDEA", "#FD79A8", "#00CEC9", "#FDCB6E"
]


# %%
# MAGIC %md
# MAGIC ## Step 1: Load Gold Data

# %%
features_df = spark.table(f"{catalog}.{gold}.customer_features")
segments_df = spark.table(f"{catalog}.{gold}.customer_segments")
centroids_df = spark.table(f"{catalog}.{gold}.segment_centroids")

# Join features with segment labels
labeled_df = features_df.join(segments_df.select("customer_id", "segment_id", "segment_label"), "customer_id", "inner")

# Convert to Pandas for visualization
labeled_pd = labeled_df.toPandas()
centroids_pd = centroids_df.toPandas()

n_clusters = labeled_pd["segment_id"].nunique()
cluster_colors = [PALETTE[i % len(PALETTE)] for i in range(n_clusters)]

print(f"Loaded {len(labeled_pd):,} customers across {n_clusters} segments")
labeled_pd.head()


# %%
# MAGIC %md
# MAGIC ## Chart 1: 2D Scatter Plot — Customers Coloured by Segment
# MAGIC *Plots customers using recency_days (x) vs total_spend (y), coloured by segment assignment.*

# %%
fig, ax = plt.subplots(figsize=(12, 8))
fig.patch.set_facecolor("#1a1a2e")
ax.set_facecolor("#16213e")

for i, (sid, group) in enumerate(labeled_pd.groupby("segment_id")):
    label_name = group["segment_label"].iloc[0] if "segment_label" in group.columns else f"Segment {sid}"
    ax.scatter(
        group["recency_days"],
        group["total_spend"].clip(upper=group["total_spend"].quantile(0.95)),
        c=cluster_colors[int(sid) % len(cluster_colors)],
        alpha=0.6,
        s=30,
        label=f"{sid}: {label_name}",
        edgecolors="none",
    )

ax.set_title("Customer Segments — Recency vs. Total Spend", color="white", fontsize=14, pad=15)
ax.set_xlabel("Recency (days since last order)", color="#aaaaaa")
ax.set_ylabel("Total Spend ($)", color="#aaaaaa")
ax.tick_params(colors="#aaaaaa")
ax.spines[:].set_color("#333355")
legend = ax.legend(loc="upper right", framealpha=0.2, labelcolor="white", fancybox=True)
plt.tight_layout()
display(fig)
plt.close()


# %%
# MAGIC %md
# MAGIC ## Chart 2: Cluster Size Bar Chart — Customers per Segment

# %%
counts = labeled_pd.groupby("segment_id")["customer_id"].count().reset_index()
counts.columns = ["segment_id", "count"]
counts = counts.sort_values("segment_id")

if "segment_label" in labeled_pd.columns:
    label_map = labeled_pd[["segment_id", "segment_label"]].drop_duplicates().set_index("segment_id")["segment_label"].to_dict()
    counts["label"] = counts["segment_id"].map(label_map)
else:
    counts["label"] = counts["segment_id"].apply(lambda x: f"Segment {x}")

fig, ax = plt.subplots(figsize=(12, 6))
fig.patch.set_facecolor("#1a1a2e")
ax.set_facecolor("#16213e")

bars = ax.bar(
    counts["segment_id"],
    counts["count"],
    color=[cluster_colors[int(i) % len(cluster_colors)] for i in counts["segment_id"]],
    edgecolor="none",
    width=0.6,
)

for bar, val in zip(bars, counts["count"]):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height() + 5,
        f"{val:,}",
        ha="center", va="bottom", color="white", fontsize=10,
    )

ax.set_xticks(counts["segment_id"])
ax.set_xticklabels(counts["label"], rotation=20, ha="right", color="#aaaaaa", fontsize=9)
ax.set_title("Customer Count per Segment", color="white", fontsize=14, pad=15)
ax.set_ylabel("Number of Customers", color="#aaaaaa")
ax.tick_params(colors="#aaaaaa")
ax.spines[:].set_color("#333355")
ax.set_ylim(0, counts["count"].max() * 1.15)
plt.tight_layout()
display(fig)
plt.close()


# %%
# MAGIC %md
# MAGIC ## Charts 3 & 4: Elbow Chart (Inertia vs K) + Silhouette Score vs K
# MAGIC *Re-runs KMeans over K=2..8 using the scaled feature matrix to show optimal K selection.*

# %%
if HAS_SKLEARN:
    numeric_cols = [
        "tenure_days", "total_orders", "total_spend", "avg_order_value",
        "recency_days", "promo_use_ratio", "loyalty_points", "loyalty_tier_code"
    ]
    X = labeled_pd[numeric_cols].fillna(0).values
    X_scaled = StandardScaler().fit_transform(X)

    k_values = range(2, 9)
    inertias, silhouettes = [], []

    print("Running K-Means sweep for K=2..8 ...")
    for k in k_values:
        km = KMeans(n_clusters=k, init="k-means++", n_init=10, max_iter=500, random_state=42)
        labels_k = km.fit_predict(X_scaled)
        inertias.append(km.inertia_)
        silhouettes.append(silhouette_score(X_scaled, labels_k))
        print(f"  K={k} | Inertia={km.inertia_:.1f} | Silhouette={silhouettes[-1]:.4f}")

    # ── Plot Elbow Chart ──────────────────────────────────────────────
    fig, axes = plt.subplots(1, 2, figsize=(14, 5))
    fig.patch.set_facecolor("#1a1a2e")

    for ax in axes:
        ax.set_facecolor("#16213e")
        ax.tick_params(colors="#aaaaaa")
        ax.spines[:].set_color("#333355")

    # Inertia
    axes[0].plot(list(k_values), inertias, "o-", color="#6C63FF", linewidth=2.5, markersize=7)
    axes[0].fill_between(list(k_values), inertias, alpha=0.15, color="#6C63FF")
    axes[0].set_title("Elbow Chart — Inertia vs K", color="white", fontsize=13)
    axes[0].set_xlabel("Number of Clusters (K)", color="#aaaaaa")
    axes[0].set_ylabel("Inertia (Sum of Squared Distances)", color="#aaaaaa")

    # Silhouette
    best_k_idx = int(np.argmax(silhouettes))
    best_k = list(k_values)[best_k_idx]
    axes[1].plot(list(k_values), silhouettes, "o-", color="#43CFAF", linewidth=2.5, markersize=7)
    axes[1].fill_between(list(k_values), silhouettes, alpha=0.15, color="#43CFAF")
    axes[1].axvline(x=best_k, color="#F7B731", linestyle="--", linewidth=1.5, label=f"Best K={best_k}")
    axes[1].set_title("Silhouette Score vs K", color="white", fontsize=13)
    axes[1].set_xlabel("Number of Clusters (K)", color="#aaaaaa")
    axes[1].set_ylabel("Silhouette Score", color="#aaaaaa")
    axes[1].legend(labelcolor="white", framealpha=0.2)

    plt.suptitle(f"Cluster Count Evaluation  |  Best K = {best_k}", color="white", fontsize=12, y=1.01)
    plt.tight_layout()
    display(fig)
    plt.close()
else:
    print("⚠ scikit-learn not available. Install with: pip install scikit-learn")


# %%
# MAGIC %md
# MAGIC ## Chart 5: Per-Member Silhouette Chart
# MAGIC *Shows how well each customer fits within their assigned cluster. Negative values indicate overlap.*

# %%
if HAS_SKLEARN:
    def plot_silhouette_chart(X_scaled, labels, cluster_colors):
        n = len(np.unique(labels))
        sample_values = silhouette_samples(X_scaled, labels)
        score = silhouette_score(X_scaled, labels)

        fig, ax = plt.subplots(figsize=(10, 6))
        fig.patch.set_facecolor("#1a1a2e")
        ax.set_facecolor("#16213e")

        y_lower = 10
        for i in range(n):
            vals = np.sort(sample_values[labels == i])
            y_upper = y_lower + len(vals)
            color = cluster_colors[i % len(cluster_colors)]
            ax.fill_betweenx(np.arange(y_lower, y_upper), 0, vals,
                             facecolor=color, edgecolor=color, alpha=0.75)
            ax.text(-0.05, y_lower + 0.5 * len(vals), str(i), color="white", fontsize=9)
            y_lower = y_upper + 10

        ax.axvline(x=score, color="#F7B731", linestyle="--", linewidth=1.5,
                   label=f"Avg Silhouette = {score:.3f}")
        ax.set_title(f"Per-Member Silhouette Scores — {n} Clusters", color="white", fontsize=13)
        ax.set_xlabel("Silhouette Coefficient", color="#aaaaaa")
        ax.set_ylabel("Cluster", color="#aaaaaa")
        ax.tick_params(colors="#aaaaaa")
        ax.spines[:].set_color("#333355")
        ax.set_yticks([])
        ax.set_xticks([-0.2, 0, 0.2, 0.4, 0.6, 0.8, 1.0])
        ax.legend(labelcolor="white", framealpha=0.2)
        plt.tight_layout()
        return fig

    # Use the actual pipeline cluster labels
    seg_labels_array = labeled_pd["segment_id"].values.astype(int)
    fig = plot_silhouette_chart(X_scaled, seg_labels_array, cluster_colors)
    display(fig)
    plt.close()


# %%
# MAGIC %md
# MAGIC ## Chart 6: Feature Profile Box Plots — RFM Distributions per Segment

# %%
rfm_features = ["total_spend", "total_orders", "avg_order_value", "recency_days",
                 "promo_use_ratio", "loyalty_points", "tenure_days"]

max_cols = 4
row_count = math.ceil(len(rfm_features) / max_cols)
fig, axes = plt.subplots(row_count, max_cols, figsize=(max_cols * 4, row_count * 4))
fig.patch.set_facecolor("#1a1a2e")

axes_flat = axes.flatten() if hasattr(axes, "flatten") else [axes]

for idx, feature in enumerate(rfm_features):
    ax = axes_flat[idx]
    ax.set_facecolor("#16213e")
    ax.tick_params(colors="#aaaaaa", labelsize=8)
    ax.spines[:].set_color("#333355")

    data_per_cluster = [
        labeled_pd[labeled_pd["segment_id"] == sid][feature].dropna().values
        for sid in sorted(labeled_pd["segment_id"].unique())
    ]
    bplot = ax.boxplot(data_per_cluster, patch_artist=True, notch=False,
                       medianprops=dict(color="white", linewidth=2))
    for patch, color in zip(bplot["boxes"], cluster_colors):
        patch.set_facecolor(color)
        patch.set_alpha(0.75)
        patch.set_edgecolor("white")

    ax.set_title(feature.replace("_", " ").title(), color="white", fontsize=9)
    ax.set_xlabel("Segment", color="#aaaaaa", fontsize=7)

# Hide unused axes
for idx in range(len(rfm_features), len(axes_flat)):
    axes_flat[idx].set_visible(False)

fig.suptitle("RFM Feature Distributions per Segment", color="white", fontsize=13, y=1.01)
plt.tight_layout()
display(fig)
plt.close()


# %%
# MAGIC %md
# MAGIC ## Chart 7: Centroid Radar / Spider Chart — Per-Segment Average Metrics

# %%
radar_metrics = ["avg_total_spend", "avg_total_orders", "avg_order_value",
                 "avg_recency_days", "promo_usage_pct", "avg_loyalty_points"]

available = [m for m in radar_metrics if m in centroids_pd.columns]
if len(available) >= 3:
    n_metrics = len(available)
    angles = np.linspace(0, 2 * np.pi, n_metrics, endpoint=False).tolist()
    angles += angles[:1]  # close the polygon

    fig, ax = plt.subplots(figsize=(10, 8), subplot_kw=dict(polar=True))
    fig.patch.set_facecolor("#1a1a2e")
    ax.set_facecolor("#16213e")

    # Normalise each metric to 0-1
    normed = centroids_pd[available].copy()
    for col in available:
        col_range = normed[col].max() - normed[col].min()
        normed[col] = (normed[col] - normed[col].min()) / (col_range if col_range > 0 else 1)

    for i, row in normed.iterrows():
        values = row[available].tolist() + row[available].tolist()[:1]
        color = cluster_colors[int(centroids_pd.loc[i, "segment_id"]) % len(cluster_colors)]
        label = centroids_pd.loc[i, "segment_label"] if "segment_label" in centroids_pd.columns else f"Seg {i}"
        ax.plot(angles, values, "o-", linewidth=2, color=color, label=label)
        ax.fill(angles, values, alpha=0.15, color=color)

    ax.set_xticks(angles[:-1])
    ax.set_xticklabels([m.replace("_", " ").title() for m in available],
                       color="white", size=9)
    ax.tick_params(colors="#aaaaaa")
    ax.set_yticklabels([])
    ax.spines["polar"].set_color("#333355")
    ax.set_title("Segment Centroid Radar Chart", color="white", fontsize=14, pad=20)
    legend = ax.legend(loc="upper right", bbox_to_anchor=(1.3, 1.1),
                       labelcolor="white", framealpha=0.2, fontsize=9)
    plt.tight_layout()
    display(fig)
    plt.close()
else:
    print(f"⚠ Not enough centroid metrics available. Found: {available}")


# %%
# MAGIC %md
# MAGIC ## Chart 8: Promo Usage Stacked Bar — Promo vs Non-Promo Orders per Segment

# %%
promo_agg = (
    labeled_pd.groupby("segment_id")
    .agg(promo_orders=("promo_orders", "sum"), total_orders=("total_orders", "sum"))
    .reset_index()
)
promo_agg["non_promo"] = promo_agg["total_orders"] - promo_agg["promo_orders"]
promo_agg["promo_pct"] = promo_agg["promo_orders"] / promo_agg["total_orders"].replace(0, 1)

fig, ax = plt.subplots(figsize=(12, 6))
fig.patch.set_facecolor("#1a1a2e")
ax.set_facecolor("#16213e")

x = promo_agg["segment_id"].values
ax.bar(x, promo_agg["promo_pct"], color=[cluster_colors[int(i) % len(cluster_colors)] for i in x],
       label="Promo Orders", edgecolor="none")
ax.bar(x, 1 - promo_agg["promo_pct"],
       bottom=promo_agg["promo_pct"],
       color=[cluster_colors[int(i) % len(cluster_colors)] for i in x],
       alpha=0.2, label="Non-Promo Orders", edgecolor="none")

for xi, pct in zip(x, promo_agg["promo_pct"]):
    ax.text(xi, pct / 2, f"{pct*100:.1f}%", ha="center", va="center",
            color="white", fontsize=9, fontweight="bold")

ax.set_xticks(x)
ax.set_xticklabels([f"Seg {i}" for i in x], color="#aaaaaa")
ax.set_ylabel("Proportion of Orders", color="#aaaaaa")
ax.set_ylim(0, 1)
ax.set_title("Promotion Usage Rate per Segment", color="white", fontsize=14, pad=15)
ax.tick_params(colors="#aaaaaa")
ax.spines[:].set_color("#333355")
legend = ax.legend(labelcolor="white", framealpha=0.2)
plt.tight_layout()
display(fig)
plt.close()


# %%
# MAGIC %md
# MAGIC ## Chart 9: Loyalty Tier Distribution — Mosaic / Stacked Area per Segment

# %%
if "loyalty_tier" in labeled_pd.columns:
    tier_order = ["platinum", "gold", "silver", "bronze", "non-member"]
    tier_colors = {"platinum": "#E5E4E2", "gold": "#F7B731", "silver": "#aaaaaa",
                   "bronze": "#CD7F32", "non-member": "#555566"}

    tier_counts = (
        labeled_pd.groupby(["segment_id", "loyalty_tier"])
        .size()
        .unstack(fill_value=0)
    )
    # Reorder columns
    ordered_cols = [t for t in tier_order if t in tier_counts.columns]
    tier_pcts = tier_counts[ordered_cols].div(tier_counts.sum(axis=1), axis=0)

    fig, ax = plt.subplots(figsize=(13, 6))
    fig.patch.set_facecolor("#1a1a2e")
    ax.set_facecolor("#16213e")

    bottoms = np.zeros(len(tier_pcts))
    for tier in ordered_cols:
        vals = tier_pcts[tier].values
        color = tier_colors.get(tier, "#888888")
        bars = ax.bar(tier_pcts.index, vals, bottom=bottoms,
                      color=color, label=tier.title(), edgecolor="#1a1a2e", width=0.6)
        for bar, val, bot in zip(bars, vals, bottoms):
            if val > 0.05:
                ax.text(bar.get_x() + bar.get_width() / 2,
                        bot + val / 2, f"{val*100:.0f}%",
                        ha="center", va="center", fontsize=8,
                        color="black" if tier in ("platinum", "gold", "silver") else "white")
        bottoms += vals

    ax.set_xticks(tier_pcts.index)
    ax.set_xticklabels([f"Segment {i}" for i in tier_pcts.index], color="#aaaaaa")
    ax.set_ylabel("Proportion of Customers", color="#aaaaaa")
    ax.set_ylim(0, 1)
    ax.set_title("Loyalty Tier Distribution per Segment", color="white", fontsize=14, pad=15)
    ax.tick_params(colors="#aaaaaa")
    ax.spines[:].set_color("#333355")
    legend = ax.legend(loc="upper right", framealpha=0.2, labelcolor="white",
                       title="Loyalty Tier", title_fontsize=9)
    plt.tight_layout()
    display(fig)
    plt.close()
else:
    print("⚠ loyalty_tier column not found in labeled data.")

# %%
print("EDA Visualization notebook complete. All charts rendered successfully.")
