"""
SPARQL Configuration and Constants

This module centralizes all SPARQL prefixes, URIs, and constants used throughout
the codebase. By maintaining these in one place, updates to URIs or prefixes only
need to be made once, reducing maintenance burden and preventing inconsistencies.
"""

import os
from helpers import log

# ==============================================================================
# SPARQL NAMESPACE PREFIXES
# ==============================================================================
# Maps prefix names to their full URIs for use in SPARQL queries

SPARQL_PREFIXES = {
    "mu": "http://mu.semte.ch/vocabularies/core/",
    "foaf": "http://xmlns.com/foaf/0.1/",
    "airo": "https://w3id.org/airo#",
    "example": "http://www.example.org/",
    "ex": "http://example.org/",
    "prov": "http://www.w3.org/ns/prov#",
    "lblod": "https://data.vlaanderen.be/ns/lblod#",
    "oa": "http://www.w3.org/ns/oa#",
    "dct": "http://purl.org/dc/terms/",
    "dcterms": "http://purl.org/dc/terms/",
    "nif": "http://persistence.uni-leipzig.org/nlp2rdf/ontologies/nif-core#",
    "locn": "http://www.w3.org/ns/locn#",
    "geosparql": "http://www.opengis.net/ont/geosparql#",
    "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
    "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    "xsd": "http://www.w3.org/2001/XMLSchema#",
    "skos": "http://www.w3.org/2004/02/skos/core#",
    "adms": "http://www.w3.org/ns/adms#",
    "task": "http://redpencil.data.gift/vocabularies/tasks/",
    "nfo": "http://www.semanticdesktop.org/ontologies/2007/03/22/nfo#",
    "eli": "http://data.europa.eu/eli/ontology#",
    "eli-dl": "http://data.europa.eu/eli/eli-draft-legislation-ontology#",
    "dqv": "http://www.w3.org/ns/dqv#",
    "sd": "https://w3id.org/okn/o/sd#",
    "schema": "https://schema.org/",
    "epvoc": "https://data.europarl.europa.eu/def/epvoc#",
    "nie": "http://www.semanticdesktop.org/ontologies/2007/01/19/nie#",
    "harvesting": "http://lblod.data.gift/vocabularies/harvesting/",
    "org": "http://www.w3.org/ns/org#",
    "besluit": "http://data.vlaanderen.be/ns/besluit#",
    "ext": "http://mu.semte.ch/vocabularies/ext/",
    "annotations": "http://data.lblod.info/id/annotations/",
    "expressions": "http://data.lblod.info/id/expressions/",
    "locations": "http://data.lblod.info/id/locations/",
    "people": "http://data.lblod.info/id/people/",
    "organizations": "http://data.lblod.info/id/organizations/",
    "legal_expressions": "http://data.lblod.info/id/legal-expressions/",
    "works": "http://data.lblod.info/id/works/",
    "linguistics_translations": "http://purl.org/linguistics/gold/translation",
    "text_position_selectors": "http://data.lblod.info/id/text-position-selectors/",
    "statements": "http://data.lblod.info/id/statements/",
    "specific_resources": "http://data.lblod.info/id/specific-resources/",
    "tcs": "https://w3id.org/tcs#",
    "ai-call": "http://data.lblod.info/id/ai-call/"
}

# ==============================================================================
# GRAPH URIs
# ==============================================================================
# Named graphs in the RDF store

GRAPHS = {
    # SHARED GRAPHS
    "public": os.getenv('PUBLIC_GRAPH', "http://mu.semte.ch/graphs/public"),
    # INPUT GRAPHS
    "jobs": os.getenv('JOB_GRAPH', "http://mu.semte.ch/graphs/jobs"),
    "data_containers": os.getenv('DATA_CONTAINER_GRAPH', "http://mu.semte.ch/graphs/data-containers"),
    "harvest_collections": os.getenv('HARVEST_COLLECTIONS_GRAPH', "http://mu.semte.ch/graphs/harvest-collections"),
    "remote_objects": os.getenv('REMOTE_OBJECT_GRAPH', "http://mu.semte.ch/graphs/remote-objects"),
    "files": os.getenv('FILES_GRAPH', "http://mu.semte.ch/graphs/files"),
    "oparl_temp": os.getenv('OPARL_TEMP_GRAPH', "http://mu.semte.ch/graphs/oparl-temp"),
    "oslo_temp": os.getenv('OSLO_TEMP_GRAPH', "http://mu.semte.ch/graphs/oslo-temp"),
    # OUTPUT GRAPHS
    "expressions": os.getenv('EXPRESSIONS_GRAPH', "http://mu.semte.ch/graphs/expressions"),
    "works": os.getenv('WORKS_GRAPH', "http://mu.semte.ch/graphs/works"),
    "manifestations": os.getenv('MANIFESTATIONS_GRAPH', "http://mu.semte.ch/graphs/manifestations"),
    "ai": os.getenv('AI_GRAPH', "http://mu.semte.ch/graphs/ai"),

}

# ==============================================================================
# AI CALL URI
# ==============================================================================

AI_CALL_BASE_URI = "http://data.lblod.info/id/ai-call/"

# ==============================================================================
# ORGANIZATION & AGENT URIs
# ==============================================================================

ORGANIZATIONS = {
    "digiteam": "https://www.vlaanderen.be/organisaties/administratieve-diensten-van-de-vlaamse-overheid/beleidsdomein-kanselarij-bestuur-buitenlandse-zaken-en-justitie/agentschap-binnenlands-bestuur/digiteam",
}

# ==============================================================================
# JOB STATUS URIs
# ==============================================================================

JOB_STATUS_BASE = "http://redpencil.data.gift/id/concept/JobStatus"

JOB_STATUSES = {
    "scheduled": f"{JOB_STATUS_BASE}/scheduled",
    "busy": f"{JOB_STATUS_BASE}/busy",
    "success": f"{JOB_STATUS_BASE}/success",
    "failed": f"{JOB_STATUS_BASE}/failed",
}

# ==============================================================================
# TASK OPERATION URIs
# ==============================================================================

TASK_OPERATIONS = {
    "entity_extraction": "http://lblod.data.gift/id/jobs/concept/TaskOperation/entity-extracting",
    "model_annotation": "http://lblod.data.gift/id/jobs/concept/TaskOperation/model-annotating",
    "model_batch_annotation": "http://lblod.data.gift/id/jobs/concept/TaskOperation/model-batch-annotating",
    "classifier_training": "http://lblod.data.gift/id/jobs/concept/TaskOperation/classifier-training",
    "geo_extraction": "http://lblod.data.gift/id/jobs/concept/TaskOperation/geo-extracting",
    "translation": "http://lblod.data.gift/id/jobs/concept/TaskOperation/translating",
    "segmentation": "http://lblod.data.gift/id/jobs/concept/TaskOperation/segmenting",
    "pdf_scraping": "http://lblod.data.gift/id/jobs/concept/TaskOperation/pdf-scraping",
    "pdf_content_extraction": "http://lblod.data.gift/id/jobs/concept/TaskOperation/pdf-to-eli",
    "codelist_annotation": "http://lblod.data.gift/id/jobs/concept/TaskOperation/codelist-matching/annotate",
    "codelist_training": "http://lblod.data.gift/id/jobs/concept/TaskOperation/codelist-matching/train",
    "codelist_classifier_annotation": "http://lblod.data.gift/id/jobs/concept/TaskOperation/codelist-matching/classifier-annotate",
    "codelist_assess_impact": "http://lblod.data.gift/id/jobs/concept/TaskOperation/codelist-matching/assess-impact",
}

# ==============================================================================
# AGENT TYPES
# ==============================================================================

AGENT_TYPES = {
    "person": "http://www.w3.org/ns/prov#Person",
    "ai_component": "https://data.vlaanderen.be/ns/lblod#AIComponent",
}


# ==============================================================================
# LANGUAGE MAPPINGS
# ==============================================================================

LANGUAGE_CODE_TO_URI = {
    'nl': "http://publications.europa.eu/resource/authority/language/NLD",
    'de': "http://publications.europa.eu/resource/authority/language/DEU",
    'en': "http://publications.europa.eu/resource/authority/language/ENG",
}

LANGUAGE_URI_TO_CODE = {
    "http://publications.europa.eu/resource/authority/language/NLD": "nl",
    "http://publications.europa.eu/resource/authority/language/DEU": "de",
    "http://publications.europa.eu/resource/authority/language/ENG": "en",
}

# ==============================================================================
# ONTOLOGY CLASS TYPES
# ==============================================================================

ONTOLOGY_CLASSES = {
    "location": "http://purl.org/dc/terms/Location",
    "address": "http://www.w3.org/ns/locn#Address",
    "street_name": "https://data.vlaanderen.be/ns/adres#Straatnaam",
    "annotation": "http://www.w3.org/ns/oa#Annotation",
    "ai_system": "https://w3id.org/airo#AISystem",
    "ai_developer": "https://w3id.org/airo#AIDeveloper",
    "ai_component": "https://data.vlaanderen.be/ns/lblod#AIComponent",
}

# ==============================================================================
# AGENT VERSIONING
# ==============================================================================

BASE_AGENT_URI = os.getenv("BASE_AGENT_URI", "http://lblod.data.gift/id/components/")
BASE_CONFIG_URI = os.getenv("BASE_CONFIG_URI", "http://lblod.data.gift/id/configurations/")


def get_config_env_vars() -> list[str]:
    """
    Names of the environment variables that are stored as the agent's config.

    Configured with the comma-separated `CONFIG_ENV_VARS` environment variable,
    e.g. `CONFIG_ENV_VARS=MODEL_NAME,CONFIDENCE_THRESHOLD`. Names are trimmed and
    empty entries are skipped.
    """
    return [name.strip() for name in os.getenv("CONFIG_ENV_VARS", "").split(",") if name.strip()]


# configPath of the single config part that holds the whitelisted environment variables
ENVIRONMENT_CONFIG_PATH = "ENVIRONMENT"


def get_config_paths() -> list[str]:
    """
    Paths of the files that are stored as the agent's config, absolute inside the
    container, e.g. `/config/config.json`.

    Configured with the comma-separated `CONFIG_PATHS` environment variable,
    e.g. `CONFIG_PATHS=/config/config.json,/config/shapes/shape.ttl`. Paths are
    trimmed and empty entries are skipped. Relative paths are rejected, as they
    would silently resolve against the process working directory.
    """
    paths = [path.strip() for path in os.getenv("CONFIG_PATHS", "").split(",") if path.strip()]

    relative = [path for path in paths if not os.path.isabs(path)]
    if relative:
        raise ValueError(
            f"CONFIG_PATHS must contain absolute paths, got relative path(s): {', '.join(relative)}. "
            f"Prefix them with the container path, e.g. /config/{relative[0].lstrip('./')}."
        )

    return paths


# ==============================================================================
# HELPER FUNCTIONS
# ==============================================================================


def get_prefix_section() -> str:
    """
    Generate a complete SPARQL PREFIX section as a string.

    Returns:
        A string containing all PREFIX declarations suitable for prepending
        to SPARQL queries.

    Example:
        >>> query = get_prefix_section() + "SELECT ?s WHERE { ... }"
    """
    lines = ["PREFIX {0}: <{1}>".format(prefix, uri)
             for prefix, uri in SPARQL_PREFIXES.items()]
    return "\n".join(lines) + "\n"


def get_prefixes_for_query(*prefix_names: str) -> str:
    """
    Generate a SPARQL PREFIX section for only the specified prefixes.

    Args:
        *prefix_names: Variable number of prefix names to include

    Returns:
        A string containing the requested PREFIX declarations

    Example:
        >>> query = get_prefixes_for_query("oa", "prov", "mu")
        >>> query += "SELECT ?s WHERE { ... }"
    """
    lines = []
    for prefix_name in prefix_names:
        if prefix_name in SPARQL_PREFIXES:
            uri = SPARQL_PREFIXES[prefix_name]
            lines.append("PREFIX {0}: <{1}>".format(prefix_name, uri))
    if not lines:
        raise ValueError(f"No valid prefixes found in: {prefix_names}")
    return "\n".join(lines) + "\n"


def prefixed_log(message: str):
    log(f"APP: {message}")
