from pyspark.ml.classification import (
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier
)
from pyspark.ml.regression import (
    LinearRegression,
    GBTRegressor,
    RandomForestRegressor
)
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
    RegressionEvaluator
)
from pyspark.ml.feature import VectorAssembler, StandardScaler, StringIndexer
from pyspark.ml import Pipeline
from datetime import datetime
import pandas as pd


class ModelTrainer:

    def __init__(self):
        self.models = {}
        self.metrics = {}
        self.feature_importance = {}
        self.assembler_inputs = []

    # ===================== FEATURES =====================

    def prepare_features_pipeline(self, numeric_features, categorical_features):
        stages = []

        for c in categorical_features:
            stages.append(
                StringIndexer(
                    inputCol=c,
                    outputCol=f"{c}_idx",
                    handleInvalid="keep"
                )
            )

        self.assembler_inputs = numeric_features + [f"{c}_idx" for c in categorical_features]

        stages.append(
            VectorAssembler(
                inputCols=self.assembler_inputs,
                outputCol="features_raw",
                handleInvalid="skip"
            )
        )

        stages.append(
            StandardScaler(
                inputCol="features_raw",
                outputCol="features",
                withMean=True,
                withStd=True
            )
        )

        return stages

    # ===================== GENERIC TRAIN =====================

    def _train_model(self, train, test, stages, model, key, label, task):
        pipeline = Pipeline(stages=stages + [model])
    
        start = datetime.now()
        fitted = pipeline.fit(train)
        duration = (datetime.now() - start).total_seconds()
    
        preds = fitted.transform(test)
    
        if task == "classification":
            metrics = self._eval_classification(preds, label)
        else:
            metrics = self._eval_regression(preds, label)
    
            # >>> DODANE: intercept + coefficients dla Linear Regression
            if key == "linear_regression":
                lr_model = fitted.stages[-1]
    
                metrics["intercept"] = float(lr_model.intercept)
    
                metrics["coefficients"] = (
                    pd.DataFrame({
                        "feature": self.assembler_inputs,
                        "coefficient": lr_model.coefficients.toArray()
                    })
                    .sort_values("coefficient", key=abs, ascending=False)
                    .reset_index(drop=True)
                )
    
        metrics["training_time"] = duration
    
        self.models[key] = fitted
        self.metrics[key] = metrics
    
        if hasattr(fitted.stages[-1], "featureImportances"):
            self._extract_feature_importance(fitted, key)
    
        self._print_metrics(key, metrics)
        return fitted, preds


    # ===================== MODELS =====================

    def train_gbt_classifier(self, train, test, stages, label):
        return self._train_model(
            train, test, stages,
            GBTClassifier(labelCol=label, featuresCol="features"),
            "gbt_classifier",
            label,
            "classification"
        )

    def train_random_forest_classifier(self, train, test, stages, label):
        return self._train_model(
            train, test, stages,
            RandomForestClassifier(labelCol=label, featuresCol="features", numTrees=100),
            "random_forest_classifier",
            label,
            "classification"
        )

    def train_logistic_regression(self, train, test, stages, label):
        return self._train_model(
            train, test, stages,
            LogisticRegression(labelCol=label, featuresCol="features"),
            "logistic_regression",
            label,
            "classification"
        )

    def train_linear_regression(self, train, test, stages, label):
        return self._train_model(
            train, test, stages,
            LinearRegression(labelCol=label, featuresCol="features"),
            "linear_regression",
            label,
            "regression"
        )

    def train_random_forest_regressor(self, train, test, stages, label):
        return self._train_model(
            train, test, stages,
            RandomForestRegressor(labelCol=label, featuresCol="features", numTrees=100),
            "random_forest_regressor",
            label,
            "regression"
        )

    # ===================== METRICS =====================

    def _eval_classification(self, df, label):
        bc = BinaryClassificationEvaluator(labelCol=label)
        mc = MulticlassClassificationEvaluator(labelCol=label)

        return {
            "auc_roc": bc.evaluate(df),
            "accuracy": mc.evaluate(df, {mc.metricName: "accuracy"}),
            "f1_score": mc.evaluate(df, {mc.metricName: "f1"}),
            "precision": mc.evaluate(df, {mc.metricName: "weightedPrecision"}),
            "recall": mc.evaluate(df, {mc.metricName: "weightedRecall"}),
        }

    def _eval_regression(self, df, label):
        ev = RegressionEvaluator(labelCol=label)
        return {
            "rmse": ev.evaluate(df, {ev.metricName: "rmse"}),
            "r2": ev.evaluate(df, {ev.metricName: "r2"}),
            "mae": ev.evaluate(df, {ev.metricName: "mae"}),
        }

    # ===================== FEATURE IMPORTANCE =====================

    def _extract_feature_importance(self, pipeline_model, key):
        model = pipeline_model.stages[-1]

        fi = model.featureImportances.toArray()

        self.feature_importance[key] = (
            pd.DataFrame({
                "feature": self.assembler_inputs,
                "importance": fi
            })
            .sort_values("importance", ascending=False)
            .reset_index(drop=True)
        )

    # ===================== PRINT =====================

    def _print_metrics(self, name, m):
        print(f"\n--- {name.upper()} ---")
        for k, v in m.items():
            print(f"{k}: {v:.4f}" if isinstance(v, float) else f"{k}: {v}")

    def get_summary_df(self):
        rows = []
    
        for name, m in self.metrics.items():
            row = {"model": name}
            for k, v in m.items():
                if isinstance(v, (int, float)):
                    row[k] = v
            rows.append(row)
    
        return pd.DataFrame(rows)

