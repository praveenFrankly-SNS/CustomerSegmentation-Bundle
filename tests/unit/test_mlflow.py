import pytest
from unittest.mock import MagicMock, patch
from src.mlflow.experiment import setup_mlflow_experiment
from src.mlflow.logging import log_pipeline_parameters, log_pipeline_metrics
from src.mlflow.registry import register_trained_model

def test_setup_mlflow_experiment():
    config = {
        "mlflow": {
            "experiment_path": "/Shared/Test_Experiment"
        }
    }
    with patch("mlflow.set_experiment") as mock_set:
        path = setup_mlflow_experiment(config)
        assert path == "/Shared/Test_Experiment"
        mock_set.assert_called_once_with("/Shared/Test_Experiment")

def test_log_pipeline_parameters():
    config = {
        "model": {
            "algorithm": "kmeans",
            "parameters": {
                "k": 5,
                "seed": 42
            }
        },
        "scaling": {
            "method": "standard"
        },
        "features": ["f1", "f2"]
    }
    with patch("mlflow.log_params") as mock_log:
        log_pipeline_parameters(config)
        mock_log.assert_called_once()
        logged_args = mock_log.call_args[0][0]
        assert logged_args["algorithm"] == "kmeans"
        assert logged_args["k"] == 5
        assert logged_args["scaling_method"] == "standard"
        assert logged_args["features_list"] == "f1,f2"

def test_log_pipeline_metrics():
    metrics = {
        "silhouette_score": 0.45,
        "davies_bouldin_index": 0.82,
        "inertia": 120.0,
        "cluster_count": 5,
        "customer_count": 1000,
        "feature_count": 2
    }
    durations = {
        "training": 10.0,
        "prediction": 5.0,
        "evaluation": 2.0,
        "total": 17.0
    }
    with patch("mlflow.log_metrics") as mock_log:
        log_pipeline_metrics(metrics, durations)
        assert mock_log.call_count == 2 # logged once for metrics, once for durations

def test_register_trained_model():
    config = {
        "mlflow": {
            "registered_model_name": "test_model"
        }
    }
    mock_model = MagicMock()
    with patch("mlflow.spark.log_model") as mock_log_model, \
         patch("mlflow.active_run") as mock_active_run, \
         patch("mlflow.register_model") as mock_reg_model:
         
         # Mock active run id
         mock_active_run.return_value.info.run_id = "run-123"
         register_trained_model(mock_model, config)
         
         mock_log_model.assert_called_once_with(spark_model=mock_model, artifact_path="model")
         mock_reg_model.assert_called_once_with(model_uri="runs:/run-123/model", name="test_model")
