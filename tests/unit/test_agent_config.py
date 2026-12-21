"""Tests for the agent config that is written to the triplestore.

The config is now built from a whitelist of environment variables (`CONFIG_ENV_VARS`)
and linked to a build uri passed to ``write_agent_info``. The mu-python ``helpers``
runtime (SPARQL ``query``/``update``) is stubbed so no triplestore is needed.
"""
import io
import os
import sys
import types
from unittest.mock import MagicMock

import pytest

# stub the mu-python runtime before importing the module under test
_helpers = types.ModuleType("helpers")
_helpers.log = MagicMock()
_helpers.logger = MagicMock()
_helpers.query = MagicMock()
_helpers.update = MagicMock()
sys.modules["helpers"] = _helpers

_escape_helpers = types.ModuleType("escape_helpers")
_escape_helpers.sparql_escape_uri = lambda uri: f"<{uri}>"
_escape_helpers.sparql_escape_string = lambda value: '"""' + value.replace('"""', '\\"""') + '"""'
_escape_helpers.sparql_escape_datetime = MagicMock()
_escape_helpers.sparql_escape_int = MagicMock()
_escape_helpers.sparql_escape_float = MagicMock()
sys.modules["escape_helpers"] = _escape_helpers

from decide_ai_service_base import util  # noqa: E402
from decide_ai_service_base.sparql_config import (  # noqa: E402
    get_config_env_vars,
    get_config_paths,
)


def _no_agent_result(*_args, **_kwargs):
    return {"results": {"bindings": []}}


@pytest.fixture(autouse=True)
def reset_state(monkeypatch):
    util.app.state.agent_uris = {}
    util.app.state.config_uri = None
    _helpers.query.reset_mock()
    _helpers.update.reset_mock()
    # default triplestore response: nothing found, no existing agent uri is bound
    _helpers.query.side_effect = _no_agent_result
    # keep the whitelist and the referenced vars isolated from the host environment
    for name in ("CONFIG_ENV_VARS", "CONFIG_PATHS", "MODEL_NAME", "THRESHOLD"):
        monkeypatch.delenv(name, raising=False)


def test_get_config_env_vars_parses_and_trims_list(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", " MODEL_NAME, ,THRESHOLD ")
    assert get_config_env_vars() == ["MODEL_NAME", "THRESHOLD"]


def test_get_config_env_vars_defaults_to_empty(monkeypatch):
    assert get_config_env_vars() == []


def test_fetch_config_bundles_whitelisted_env_vars_in_one_part(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME, THRESHOLD")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    monkeypatch.setenv("THRESHOLD", "0.9")

    # one part holding all env vars as .env contents, no part per variable
    assert util.fetch_config() == {
        "ENVIRONMENT": "MODEL_NAME=mistral-medium-3.5\nTHRESHOLD=0.9\n"
    }


def test_fetch_config_skips_env_vars_that_are_not_set(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME,THRESHOLD")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")

    assert util.fetch_config() == {"ENVIRONMENT": "MODEL_NAME=mistral-medium-3.5\n"}


def test_fetch_config_has_no_environment_part_without_env_vars(monkeypatch):
    assert util.fetch_config() == {}


def test_format_env_file_quotes_values_that_need_it():
    assert util.format_env_file({
        "PLAIN": "simple",
        "EMPTY": "",
        "SPACED": "two words",
        "QUOTED": 'a "b"',
        "DOLLAR": "$VAR",
        "HASH": "x#y",
        "BACKSLASH": "a\\b",
    }) == (
        "PLAIN=simple\n"
        'EMPTY=""\n'
        'SPACED="two words"\n'
        'QUOTED="a \\"b\\""\n'
        "DOLLAR=$VAR\n"  # no escape: a .env parser keeps the backslash of \$
        'HASH="x#y"\n'
        'BACKSLASH="a\\\\b"\n'
    )


def test_format_env_file_round_trips_through_a_dotenv_parser():
    dotenv = pytest.importorskip("dotenv", reason="python-dotenv is needed to verify the .env format")
    values = {
        "PLAIN": "simple",
        "EMPTY": "",
        "SPACED": "two words",
        "QUOTED": 'a "b"',
        "DOLLAR": "$VAR",
        "HASH": "x#y",
        "BACKSLASH": "a\\b",
        "NEWLINE": "line1\nline2",
        "URL": "http://mu.semte.ch/graphs/harvesting",
        "EQUALS": "a=b",
        "TAB": "a\tb",
    }

    rendered = util.format_env_file(values)

    assert dotenv.dotenv_values(stream=io.StringIO(rendered)) == values


def test_get_config_paths_parses_and_trims_list(monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", " /config/a.json, ,/config/b.json ")
    assert get_config_paths() == ["/config/a.json", "/config/b.json"]


def test_get_config_paths_defaults_to_empty(monkeypatch):
    assert get_config_paths() == []


@pytest.mark.parametrize("value", ["config.json", "./config.json", "/config/config.json,shapes/shape.ttl", "../config.json"])
def test_get_config_paths_rejects_relative_paths(monkeypatch, value):
    monkeypatch.setenv("CONFIG_PATHS", value)

    with pytest.raises(ValueError, match="absolute"):
        get_config_paths()


def test_get_config_paths_mentions_the_offending_path(monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", "/config/config.json,shapes/shape.ttl")

    with pytest.raises(ValueError, match="shapes/shape.ttl"):
        get_config_paths()


def test_fetch_config_rejects_relative_paths(monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", "config.json")

    with pytest.raises(ValueError, match="absolute"):
        util.fetch_config()


@pytest.fixture
def config_dir(tmp_path):
    """A tmp stand-in for the container's /config (example/a.json, example/b.json).

    `CONFIG_PATHS` holds absolute container paths, so tests point it at files under
    this directory and expect the parts keyed by those same absolute paths.
    """
    mount = tmp_path / "config"
    (mount / "example").mkdir(parents=True)
    (mount / "example" / "a.json").write_text('{ "foo": 1 }')
    (mount / "example" / "b.json").write_text('{ "bar": 12 }')
    return mount


def test_fetch_config_reads_whitelisted_config_files(config_dir, monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", f"{config_dir}/example/b.json")

    # keyed by the path inside /config, including the mount point
    assert util.fetch_config() == {f"{config_dir}/example/b.json": '{ "bar": 12 }'}


def test_fetch_config_combines_env_vars_and_config_files(config_dir, monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    monkeypatch.setenv("CONFIG_PATHS", f"{config_dir}/example/a.json,{config_dir}/example/b.json")

    assert util.fetch_config() == {
        "ENVIRONMENT": "MODEL_NAME=mistral-medium-3.5\n",
        f"{config_dir}/example/a.json": '{ "foo": 1 }',
        f"{config_dir}/example/b.json": '{ "bar": 12 }',
    }


def test_fetch_config_reads_whitelisted_folder_recursively(config_dir, monkeypatch):
    (config_dir / "example" / "nested").mkdir()
    (config_dir / "example" / "nested" / "c.json").write_text('{ "baz": 3 }')
    monkeypatch.setenv("CONFIG_PATHS", f"{config_dir}/example")

    assert util.fetch_config() == {
        f"{config_dir}/example/a.json": '{ "foo": 1 }',
        f"{config_dir}/example/b.json": '{ "bar": 12 }',
        f"{config_dir}/example/nested/c.json": '{ "baz": 3 }',
    }


def test_fetch_config_keys_files_by_absolute_path(config_dir, monkeypatch):
    """The key is the absolute path, so the same mount hashes the same on any host."""
    monkeypatch.setenv("CONFIG_PATHS", f"{config_dir}/example/b.json")

    (key,) = util.fetch_config().keys()
    assert key == f"{config_dir}/example/b.json"
    assert os.path.isabs(key)


def test_write_agent_info_stores_config_files(config_dir, monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", f"{config_dir}/example/b.json")

    util.write_agent_info("http://example.org/components/x/v1")

    statements = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "ext:configPath " + _escape_helpers.sparql_escape_string(f"{config_dir}/example/b.json") in statements
    assert _escape_helpers.sparql_escape_string('{ "bar": 12 }') in statements
    # only the whitelisted file is stored
    assert "example/a.json" not in statements
    # the compose file is still not included
    assert "docker-compose.yml:service" not in statements


def test_write_agent_info_registers_multiple_agents(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")

    util.write_agent_info("http://example.org/components/x/v1")
    util.write_agent_info("http://example.org/components/y/v1")

    written = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "<http://example.org/components/x/v1>" in written
    assert "<http://example.org/components/y/v1>" in written
    # both agents share the one config written for this service run
    assert util.app.state.config_uri is not None


def test_write_agent_info_stores_env_config(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")

    util.write_agent_info("http://example.org/components/x/v1")

    statements = "\n".join(call.args[0] for call in _helpers.update.call_args_list)

    # the config records its content hash; no build is stored, the agent's
    # prov:specializationOf already identifies the tagged service
    assert "ext:configHash " in statements
    assert "ext:hasBuild" not in statements
    # all env vars are written as a single part, keyed ENVIRONMENT, holding .env contents
    assert "ext:configPath " + _escape_helpers.sparql_escape_string("ENVIRONMENT") in statements
    assert "MODEL_NAME=mistral-medium-3.5" in statements
    # no part is written per variable
    assert "ext:configPath " + _escape_helpers.sparql_escape_string("MODEL_NAME") not in statements
    # the compose file is no longer included
    assert "docker-compose.yml:service" not in statements


def test_config_hash_is_stable_for_identical_config():
    config = {"MODEL_NAME": "mistral-medium-3.5", "THRESHOLD": "0.9"}

    assert util.get_config_hash(config) == util.get_config_hash(dict(config))


def test_config_hash_changes_with_config():
    assert util.get_config_hash({"MODEL_NAME": "a"}) != util.get_config_hash({"MODEL_NAME": "b"})


def test_config_hash_ignores_config_order():
    assert (
        util.get_config_hash({"A": "1", "B": "2"})
        == util.get_config_hash({"B": "2", "A": "1"})
    )


def test_config_hash_is_stable_across_restarts(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME,THRESHOLD")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    monkeypatch.setenv("THRESHOLD", "0.9")

    def written_hash():
        statements = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
        return next(line for line in statements.splitlines() if "ext:configHash" in line)

    util.write_agent_info("http://example.org/components/x/v1")
    first = written_hash()

    # a second service start with the same config must look up the same hash
    util.app.state.config_uri = None
    util.app.state.agent_uris = {}
    _helpers.update.reset_mock()
    util.write_agent_info("http://example.org/components/x/v1")

    assert written_hash() == first


def test_same_config_reuses_config_across_builds(monkeypatch):
    """The build is not part of the config identity: the agent's specialization identifies it."""
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")

    util.write_agent_info("http://example.org/components/x/v1")
    first_lookup = _helpers.query.call_args_list[0].args[0]

    # simulate a restart in another build with unchanged config
    util.app.state.config_uri = None
    util.app.state.agent_uris = {}
    _helpers.update.reset_mock()
    util.write_agent_info("http://example.org/components/x/v1")

    # the lookup is by the same hash, so the existing config is reused
    second_lookup = _helpers.query.call_args_list[-2].args[0]
    assert first_lookup == second_lookup


def test_write_agent_info_reuses_existing_config_for_same_hash(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    existing_uri = "http://lblod.data.gift/id/configurations/existing"
    _helpers.query.side_effect = [
        {"results": {"bindings": [{"agent_config": {"value": existing_uri}}]}},
        _no_agent_result(),
    ]

    util.write_agent_info("http://example.org/components/x/v1")

    lookup = _helpers.query.call_args_list[0].args[0]
    assert "ext:configHash" in lookup
    # no new config or config parts are written when one exists for this content
    written = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "ext:AgentConfig" not in written
    assert "ext:ConfigPart" not in written
