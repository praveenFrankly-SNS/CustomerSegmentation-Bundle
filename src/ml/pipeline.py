# =====================================================================
# Customer Segmentation — ML: Scikit-Learn Pipeline Builder
# =====================================================================
# Constructs a Scikit-Learn Pipeline bundling Scaler and KMeans.
# Designed for compatibility with Databricks Serverless / Spark Connect compute.
# =====================================================================

from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler, MinMaxScaler
from sklearn.cluster import KMeans

def build_pipeline(config: dict) -> Pipeline:
    """
    Constructs a Scikit-Learn Pipeline bundling Scaler and Clustering algorithm.
    """
    features = config.get("features", [])
    scaling_method = config.get("scaling", {}).get("method", "standard").lower()
    model_cfg = config.get("model", {})
    algorithm = model_cfg.get("algorithm", "kmeans").lower()
    params = model_cfg.get("parameters", {})
    
    k = params.get("k", 5)
    seed = params.get("seed", 42)
    
    # Scaling stage
    if scaling_method == "minmax":
        scaler = MinMaxScaler()
    else:
        scaler = StandardScaler()
        
    # Clustering estimator stage
    if algorithm == "bisecting_kmeans":
        try:
            from sklearn.cluster import BisectingKMeans
            clusterer = BisectingKMeans(n_clusters=k, random_state=seed)
        except ImportError:
            clusterer = KMeans(n_clusters=k, random_state=seed, n_init='auto')
    else:
        clusterer = KMeans(n_clusters=k, random_state=seed, n_init='auto')
        
    # Assemble Pipeline
    pipeline = Pipeline([('scaler', scaler), ('clusterer', clusterer)])
    return pipeline
