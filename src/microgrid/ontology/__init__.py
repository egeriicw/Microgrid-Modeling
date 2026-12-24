"""The common vocabulary of building concepts (docs/stage-1-design.md section 4) and its strict loader.

Imports nothing else from microgrid (see tests/test_architecture.py).
"""

from microgrid.ontology.loader import load_ontology, parse_ontology
from microgrid.ontology.model import Concept, ConceptFamily, Links, Ontology, OntologyError, Problem

__all__ = [
    "Concept",
    "ConceptFamily",
    "Links",
    "Ontology",
    "OntologyError",
    "Problem",
    "load_ontology",
    "parse_ontology",
]
