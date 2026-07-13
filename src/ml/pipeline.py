from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler, MinMaxScaler
from pyspark.ml.clustering import KMeans, BisectingKMeans

def build_pipeline(config: dict) -> Pipeline:
    """
    Constructs a PySpark ML Pipeline bundling VectorAssembler, Scaler, and Clustering algorithm.
    """
    features = config.get("features", [])
    scaling_method = config.get("scaling", {}).get("method", "standard").lower()
    model_cfg = config.get("model", {})
    algorithm = model_cfg.get("algorithm", "kmeans").lower()
    params = model_cfg.get("parameters", {})
    
    k = params.get("k", 5)
    seed = params.get("seed", 42)
    
    # Stage 1: Vector Assembler
    assembler = VectorAssembler(
        inputCols=features,
        outputCol="raw_features",
        handleInvalid="keep"
    )
    
    # Stage 2: Feature Scaling
    if scaling_method == "minmax":
        scaler = MinMaxScaler(
            inputCol="raw_features",
            outputCol="scaled_features"
        )
    else:
        # Default to StandardScaler
        scaler = StandardScaler(
            inputCol="raw_features",
            outputCol="scaled_features",
            withStd=True,
            withMean=True
        )
        
    # Stage 3: Clustering Estimator
    if algorithm == "bisecting_kmeans":
        clusterer = BisectingKMeans(
            featuresCol="scaled_features",
            predictionCol="prediction",
            k=k,
            seed=seed
        )
    else:
        # Default to KMeans
        clusterer = KMeans(
            featuresCol="scaled_features",
            predictionCol="prediction",
            k=k,
            seed=seed
        )
        
    # Assemble Pipeline
    pipeline = Pipeline(stages=[assembler, scaler, clusterer])
    return pipeline
