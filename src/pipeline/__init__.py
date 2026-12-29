"""Synthetic EHR -> OMOP-style analytics warehouse, with a real DAG runner and quality tests."""

from .dag import DAG, NodeState, RunResult
from .generate import generate, inject_defects, write_raw
from .warehouse import Warehouse
from .quality import QualitySuite, build_suite, score_detection

__all__ = [
    "DAG", "NodeState", "RunResult", "generate", "inject_defects", "write_raw",
    "Warehouse", "QualitySuite", "build_suite", "score_detection",
]
__version__ = "0.1.0"
