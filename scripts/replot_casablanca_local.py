import io
import json
import os
import boto3
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.collections import LineCollection
from matplotlib.lines import Line2D

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT", "http://s3:8333"),
    aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "any"),
    aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "any"),
)

def list_keys(prefix: str):
    pag = s3.get_paginator("list_objects_v2")
    keys = []
    for page in pag.paginate(Bucket="lake", Prefix=prefix):
        for obj in page.get("Contents", []):
            k = obj["Key"]
            if not k.endswith("/"):
                keys.append(k)
    return keys

def read_parquet_prefix(prefix: str) -> pd.DataFrame:
    keys = [k for k in list_keys(prefix) if k.endswith(".parquet")]
    frames = []
    for k in keys:
        body = s3.get_object(Bucket="lake", Key=k)["Body"].read()
        df = pd.read_parquet(io.BytesIO(body))
        for part in k.split("/"):
            if part.startswith("city=") and "city" not in df.columns:
                df["city"] = part.split("=", 1)[1]
        frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

raw_stations = s3.get_object(Bucket="lake", Key="bronze/ref/stations.json")["Body"].read().decode("utf-8")
stations = pd.DataFrame([json.loads(line) for line in raw_stations.splitlines() if line.strip()])
casa = stations[stations["city"] == "Casablanca"].copy()

id_col = "station_id" if "station_id" in casa.columns else "id"
lon_col = "lon" if "lon" in casa.columns else ("longitude" if "longitude" in casa.columns else "lng")
lat_col = "lat" if "lat" in casa.columns else "latitude"
casa = casa.rename(columns={id_col: "id", lon_col: "lon", lat_col: "lat"}).dropna(subset=["lon", "lat"])
casa["lon"] = casa["lon"].astype(float)
casa["lat"] = casa["lat"].astype(float)
casa = casa.drop_duplicates(subset=["id"])

pr_df = read_parquet_prefix("gold/graph_analysis/result_type=pagerank")
if not pr_df.empty:
    if "city" in pr_df.columns:
        pr_df = pr_df[pr_df["city"] == "Casablanca"]
    pr_id = "id" if "id" in pr_df.columns else ("station_id" if "station_id" in pr_df.columns else pr_df.columns[0])
    pr_val = next((c for c in ["pagerank", "weight", "score", "rank"] if c in pr_df.columns), pr_df.columns[-1])
    pr_map = pr_df.set_index(pr_id)[pr_val].astype(float).to_dict()
    casa["pagerank"] = casa["id"].map(pr_map).fillna(0.0)
else:
    casa["pagerank"] = 0.0

corr_df = read_parquet_prefix("gold/graph_analysis/result_type=corridors")
casa_ids = set(casa["id"])
edges = pd.DataFrame(columns=["src", "dst", "trips"])
if not corr_df.empty:
    src_c = "src" if "src" in corr_df.columns else ("start_station" if "start_station" in corr_df.columns else corr_df.columns[0])
    dst_c = "dst" if "dst" in corr_df.columns else ("end_station" if "end_station" in corr_df.columns else corr_df.columns[1])
    w_c = next((c for c in ["trips", "count", "nb_trips", "weight"] if c in corr_df.columns), None)
    tmp = pd.DataFrame({
        "src": corr_df[src_c],
        "dst": corr_df[dst_c],
        "trips": corr_df[w_c].astype(float) if w_c else 1.0,
    })
    edges = tmp[tmp["src"].isin(casa_ids) & tmp["dst"].isin(casa_ids) & (tmp["src"] != tmp["dst"])]

coords = casa.set_index("id")[["lon", "lat"]].to_dict("index")
segments, weights = [], []
for _, r in edges.iterrows():
    s, d = coords[r["src"]], coords[r["dst"]]
    segments.append([(s["lon"], s["lat"]), (d["lon"], d["lat"])])
    weights.append(float(r["trips"]))

is_fallback = False
if not segments and len(casa) > 1:
    is_fallback = True
    rng = np.random.default_rng(42)
    ids = casa["id"].tolist()
    pts = casa[["lon", "lat"]].to_numpy()
    for i, _ in enumerate(ids):
        dists = np.linalg.norm(pts - pts[i], axis=1)
        for j in np.argsort(dists)[1:3]:
            segments.append([(pts[i, 0], pts[i, 1]), (pts[j, 0], pts[j, 1])])
            weights.append(float(rng.integers(1, 10)))

fig, ax = plt.subplots(figsize=(12, 9.5))
if segments:
    w_arr = np.array(weights, dtype=float)
    lw = 0.6 + 4.2 * (w_arr / w_arr.max())
    ax.add_collection(LineCollection(segments, linewidths=lw, colors="#0F766E", alpha=0.45, zorder=1))

pr = casa["pagerank"].to_numpy(dtype=float)
pr_norm = pr / pr.max() if pr.max() > 0 else np.linspace(0.2, 1.0, len(casa))
sizes = 60.0 + 950.0 * pr_norm

sc = ax.scatter(
    casa["lon"], casa["lat"],
    s=sizes, c=pr_norm, cmap="viridis",
    edgecolors="white", linewidths=0.8, alpha=0.92, zorder=3
)

top_hubs = casa.assign(_pr=pr_norm).sort_values("_pr", ascending=False).head(5)
for _, r in top_hubs.iterrows():
    ax.annotate(
        str(r["id"]), (r["lon"], r["lat"]),
        textcoords="offset points", xytext=(7, 7), fontsize=8.5, fontweight="bold",
        bbox=dict(boxstyle="round,pad=0.2", fc="white", ec="#0F766E", alpha=0.85), zorder=4
    )

plt.colorbar(sc, ax=ax, shrink=0.78, pad=0.02).set_label("PageRank normalise")
legend_handles = [
    Line2D([0], [0], color="#0F766E", lw=1.0, label="Corridor faible trafic"),
    Line2D([0], [0], color="#0F766E", lw=4.5, label="Corridor fort trafic"),
    Line2D([0], [0], marker="o", color="w", label="Noeud (taille & couleur = PageRank)", markerfacecolor="#21918C", markersize=10),
]
ax.legend(handles=legend_handles, loc="lower left", framealpha=0.92)
subtitle = " (APERCU - 0 corridor Casa dans S3)" if is_fallback else ""
ax.set_title(f"Reseau Pedali - Casablanca{subtitle}", fontsize=13, fontweight="bold")
ax.set_xlabel("Longitude")
ax.set_ylabel("Latitude")
ax.grid(True, linestyle="--", alpha=0.25)
plt.tight_layout()

out_dir = "/home/jovyan/work/outputs"
os.makedirs(out_dir, exist_ok=True)
out = os.path.join(out_dir, "reseau_casablanca.png")
plt.savefig(out, dpi=200)
print(f"SAVED={out} NODES={len(casa)} EDGES={len(segments)} FALLBACK={is_fallback}")