"""Score the long-stay network outside Spark, for the website assistant.

Pure Python (no pyspark, no numpy): the API container evaluates the network
exported by spark/ml/los_mlp.py. The job checks on held-out rows that encode()
and probability() reproduce Spark's feature vectors and probabilities.

Spark layouts mirrored here:
* StringIndexer + OneHotEncoder(dropLast=False, handleInvalid="keep"): one block
  per categorical column, one slot per label, unknown values in the block's last
  slot (block size from the fitted encoder).
* Imputer (mean) then StandardScaler(withMean, withStd): (x - mean) / std, with
  0 where std is 0 (Spark's convention).
* MultilayerPerceptronClassifier: per layer the weights are a column-major
  (outputs x inputs) matrix followed by the biases; hidden layers use the
  logistic function, the last layer softmax.
"""
from __future__ import annotations

import math

from spark.common.icd10 import category, diagnosis_group


def prepare(model: dict, record: dict) -> dict:
    """Derive the inputs the network sees from the facts of an admission (see spark/ml/los_mlp.py).

    Models trained before the diagnosis was an input have no ``diagnosis_rates``: nothing is added.
    """
    rates = model.get("diagnosis_rates")
    if rates is None:
        return record
    code, urgent = category(record.get("diagnosis_code")), record.get("urgent")
    return {**record, "gender": record.get("gender") or "UNKNOWN",
            "diagnosis_group": diagnosis_group(code),
            "diagnosis_rate": rates["codes"].get(code, rates["overall"]),
            "urgency": "unknown" if urgent is None else "urgent" if urgent else "planned"}


def encode(spec: dict, record: dict) -> list:
    """Feature vector of one visit: categorical blocks, then scaled numeric values."""
    vector = []
    for column in spec["categorical"]:
        block = [0.0] * column["size"]
        value = record.get(column["name"])
        labels = column["labels"]
        block[labels.index(value) if value in labels else len(labels)] = 1.0
        vector.extend(block)
    for column in spec["numeric"]:
        value = record.get(column["name"])
        if value is None or (isinstance(value, float) and math.isnan(value)):
            value = column["impute"]
        std = column["std"]
        vector.append((float(value) - column["mean"]) / std if std > 0 else 0.0)
    return vector


def _logistic(value: float) -> float:
    if value >= 0:
        return 1.0 / (1.0 + math.exp(-value))
    exp = math.exp(value)
    return exp / (1.0 + exp)


def probability(network: dict, vector: list) -> float:
    """Probability of the positive class (index 1) for one feature vector."""
    layers, weights = network["layers"], network["weights"]
    if len(vector) != layers[0]:
        raise ValueError(f"expected {layers[0]} features, got {len(vector)}")
    offset, values = 0, list(vector)
    for depth, (inputs, outputs) in enumerate(zip(layers, layers[1:])):
        matrix_end = offset + inputs * outputs
        result = []
        for out in range(outputs):
            total = weights[matrix_end + out]
            for position in range(inputs):
                total += weights[offset + position * outputs + out] * values[position]
            result.append(total)
        offset = matrix_end + outputs
        if depth < len(layers) - 2:
            values = [_logistic(total) for total in result]
        else:
            top = max(result)
            exps = [math.exp(total - top) for total in result]
            values = [value / sum(exps) for value in exps]
    if offset != len(weights):
        raise ValueError("weights do not match the layers")
    return values[1]


def baseline_rate(baseline: dict, record: dict) -> float:
    """Long-stay rate of the training visits of the same type and department."""
    key = f"{record.get('encounter_type')}|{record.get('department')}"
    if key in baseline["by_type_department"]:
        return baseline["by_type_department"][key]
    return baseline["by_type"].get(str(record.get("encounter_type")), baseline["overall"])


def predict(model: dict, record: dict) -> dict:
    """Network probability and baseline rate for one visit (a dict of raw inputs)."""
    return {"probability": probability(model["network"], encode(model["features"], prepare(model, record))),
            "baseline": baseline_rate(model["baseline"], record)}
