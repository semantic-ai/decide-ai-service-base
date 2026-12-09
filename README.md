# DECIDe AI Service Base package

Base package for implementing AI services in the template for the DECIDe project, containing shared code
for all service implementations.

Currently contains
- Implementations of the AI Annotation types defined in the project (= what all our services produce)
- Prefixes and other SparQL config
- Task base class, for implementing a Task in de Pipeline/Job framework
- Various utils

## Disclaimer
This package expects to be installed in the Python template (as it depends on code therein) and won't work when installed outside of this environment

## Installation
Go to the release page to download the wheel, and install with pip

## Agent Versioning

This package automatically tracks the version of the AI agent, as well as the config used for the agent. To this end, it uses the following environment variables:

- `BASE_AGENT_URI`: the base URI to create agent uris from by appending a uuid, defaults to `"http://lblod.data.gift/id/components/"`
- `BASE_CONFIG_URI`: the base URI to create agent configurations from, defaults to `"http://lblod.data.gift/id/configurations/"`
- `CONFIG_ENV_VARS`: a comma-separated list of environment variable names whose values make up this service's configuration, e.g. `"MODEL_NAME,CONFIDENCE_THRESHOLD"`. Only these variables are stored; names that are not set are skipped. Defaults to an empty list.
- `CONFIG_PATHS`: a comma-separated list of file paths in the `/config` directory that make up this service's configuration, relative to `/config`, e.g. `"example/a.json,example/b.json"`. Only these files are stored. Defaults to an empty list.

At service startup, services are required to register all their agent uris, passing the uri of their current build, by running:

```python
  write_agent_info("http://lblod.data.gift/id/components/named-entity-linking/v1.0.0", build_uri="http://lblod.data.gift/id/builds/<build-id>")
  # or in case there are multiple agents in this single service:
  write_agent_info("http://lblod.data.gift/id/components/named-entity-recognition/v1.0.0", "http://lblod.data.gift/id/components/entity-extraction/v1.0.0", build_uri="http://lblod.data.gift/id/builds/<build-id>")
  write_agent_info("http://lblod.data.gift/id/components/named-entity-recognition/v1.0.0", "http://lblod.data.gift/id/components/segmentation/v1.0.0", build_uri="http://lblod.data.gift/id/builds/<build-id>")
  write_agent_info("http://lblod.data.gift/id/components/named-entity-recognition/v1.0.0", "http://lblod.data.gift/id/components/translation/v1.0.0", build_uri="http://lblod.data.gift/id/builds/<build-id>")
  # or if your sub-component uri can be appended to the main uri:
  write_agent_info("http://lblod.data.gift/id/components/named-entity-recognition/v1.0.0", "ner_extractor", build_uri="http://lblod.data.gift/id/builds/<build-id>")
  write_agent_info("http://lblod.data.gift/id/components/named-entity-recognition/v1.0.0", "segmenter", build_uri="http://lblod.data.gift/id/builds/<build-id>")
  write_agent_info("http://lblod.data.gift/id/components/named-entity-recognition/v1.0.0", "translator", build_uri="http://lblod.data.gift/id/builds/<build-id>")
```

This will compute the config from the environment variables listed in `CONFIG_ENV_VARS` and the files listed in `CONFIG_PATHS` (read from `/config`). It hashes the config together with the `build_uri` and SHA-256 hashes them. If a config with that hash already exists, it is reused, else a new config is written and new versioned agent URIs are linked to that config. As the config is mounted into the container it can change independently of the build, so the hash — not the build uri alone — decides whether a new config is stored. Including the build uri in the hash means identical config in a different build is still stored as a separate config.

Because the config is global for the process, the first call fixes the config for the whole service run. All calls in a single service must pass the same `build_uri`; `write_agent_info` raises a `ValueError` if a later call passes a different one.

Once the agents are registered, services can simply call:

```python
get_agent_uri()
# or in case there are multiple agents in this single service
get_agent_uri("http://lblod.data.gift/id/components/entity-extraction/v1.0.0")
# or if your sub-component uri can be appended to the main uri:
get_agent_uri("ner_extractor")
```

to get the versioned agent uri to write annotation or other data for. This function will error if the agent hasn't been registered yet.

The format of the config data that is written to the triplestore is as follows

```SPARQL
PREFIX ext: <http://mu.semte.ch/vocabularies/ext/>
PREFIX mu: <http://mu.semte.ch/vocabularies/core/>
 
INSERT DATA {
    GRAPH <http://mu.semte.ch/graphs/harvesting> {
        <http://lblod.data.gift/id/configurations/81e5ad8d-471a-4e56-a506-da6f93852e92> a ext:AgentConfig ;
                mu:uuid """81e5ad8d-471a-4e56-a506-da6f93852e92""" ;
                ext:configHash """6bd0cf0b3bd176b7d32ae29ff21038ebbca1d9944f27514ffdf8ddd9b4584a89""" ;
                ext:hasBuild <http://lblod.data.gift/id/builds/6bd0cf0b-3bd1-76b7-d32a-e29ff21038eb> .
    }
};

PREFIX mu: <http://mu.semte.ch/vocabularies/core/>
PREFIX ext: <http://mu.semte.ch/vocabularies/ext/>
 
INSERT DATA {
    GRAPH <http://mu.semte.ch/graphs/harvesting> {
        <http://lblod.data.gift/id/configurations/81e5ad8d-471a-4e56-a506-da6f93852e92> ext:hasConfigFile <http://lblod.data.gift/id/configurations/part/99dfa4f4-b503-48c8-9bda-b0eff72364c1> .
        
        <http://lblod.data.gift/id/configurations/part/99dfa4f4-b503-48c8-9bda-b0eff72364c1> a ext:ConfigPart ;
                  mu:uuid """99dfa4f4-b503-48c8-9bda-b0eff72364c1""" ;
                  ext:configPath """MODEL_NAME""" ;
                  ext:configText """mistral-medium-3.5""" .
    }
};

PREFIX mu: <http://mu.semte.ch/vocabularies/core/>
PREFIX ext: <http://mu.semte.ch/vocabularies/ext/>
 
INSERT DATA {
    GRAPH <http://mu.semte.ch/graphs/harvesting> {
        <http://lblod.data.gift/id/configurations/81e5ad8d-471a-4e56-a506-da6f93852e92> ext:hasConfigFile <http://lblod.data.gift/id/configurations/part/7c2b9a52-bd3f-4bd1-b6a5-29ba64b18c8e> .
        
        <http://lblod.data.gift/id/configurations/part/7c2b9a52-bd3f-4bd1-b6a5-29ba64b18c8e> a ext:ConfigPart ;
                  mu:uuid """7c2b9a52-bd3f-4bd1-b6a5-29ba64b18c8e""" ;
                  ext:configPath """/config/example/b.json""" ;
                  ext:configText """{ \"bar\": 12 }
""" .
    }
};

PREFIX foaf: <http://xmlns.com/foaf/0.1/>
PREFIX ext: <http://mu.semte.ch/vocabularies/ext/>
PREFIX schema: <https://schema.org/>
PREFIX tcs: <https://w3id.org/tcs#>
PREFIX prov: <http://www.w3.org/ns/prov#>
PREFIX mu: <http://mu.semte.ch/vocabularies/core/>

INSERT DATA {
    GRAPH <http://mu.semte.ch/graphs/harvesting> {
        <http://lblod.data.gift/id/components/9b5d565f-184c-41e7-81b7-92a7256abbb8> a tcs:InstancePipelineComponent, foaf:Agent ;
            mu:uuid """9b5d565f-184c-41e7-81b7-92a7256abbb8""" ;
            prov:specializationOf <http://lblod.data.gift/id/components/named-entity-linking/v1.0.0> ;
            ext:hasConfig <http://lblod.data.gift/id/configurations/81e5ad8d-471a-4e56-a506-da6f93852e92> .
    }
}
```
