"""Tests for the agent config that is written to the triplestore.

The config is now built from a whitelist of environment variables (`CONFIG_ENV_VARS`)
and linked to a build uri passed to ``write_agent_info``. The mu-python ``helpers``
runtime (SPARQL ``query``/``update``) is stubbed so no triplestore is needed.
"""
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
    util.app.state.build_uri = None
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


def test_fetch_config_only_returns_whitelisted_env_vars(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME, THRESHOLD")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    monkeypatch.setenv("THRESHOLD", "0.9")

    assert util.fetch_config() == {"MODEL_NAME": "mistral-medium-3.5", "THRESHOLD": "0.9"}


def test_fetch_config_skips_env_vars_that_are_not_set(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME,THRESHOLD")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")

    assert util.fetch_config() == {"MODEL_NAME": "mistral-medium-3.5"}


def test_get_config_paths_parses_and_trims_list(monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", " example/a.json, ,example/b.json ")
    assert get_config_paths() == ["example/a.json", "example/b.json"]


def test_get_config_paths_defaults_to_empty(monkeypatch):
    assert get_config_paths() == []


@pytest.fixture
def config_dir(monkeypatch, tmp_path):
    """Point CONFIG_DIR at a tmp directory holding example/a.json and example/b.json."""
    (tmp_path / "example").mkdir()
    (tmp_path / "example" / "a.json").write_text('{ "foo": 1 }')
    (tmp_path / "example" / "b.json").write_text('{ "bar": 12 }')
    monkeypatch.setattr(util, "CONFIG_DIR", tmp_path)
    return tmp_path


def test_fetch_config_reads_whitelisted_config_files(config_dir, monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", "example/b.json")

    assert util.fetch_config() == {f"{config_dir}/example/b.json": '{ "bar": 12 }'}


def test_fetch_config_combines_env_vars_and_config_files(config_dir, monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    monkeypatch.setenv("CONFIG_PATHS", "example/a.json,example/b.json")

    assert util.fetch_config() == {
        "MODEL_NAME": "mistral-medium-3.5",
        f"{config_dir}/example/a.json": '{ "foo": 1 }',
        f"{config_dir}/example/b.json": '{ "bar": 12 }',
    }


def test_write_agent_info_stores_config_files(config_dir, monkeypatch):
    monkeypatch.setenv("CONFIG_PATHS", "example/b.json")

    util.write_agent_info("http://example.org/components/x/v1", build_uri="http://example.org/builds/abc123")

    statements = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "ext:configPath " + _escape_helpers.sparql_escape_string(f"{config_dir}/example/b.json") in statements
    assert _escape_helpers.sparql_escape_string('{ "bar": 12 }') in statements
    # only the whitelisted file is stored
    assert "example/a.json" not in statements
    # the compose file is still not included
    assert "docker-compose.yml:service" not in statements


def test_write_agent_info_requires_build_uri():
    with pytest.raises(ValueError, match="build_uri"):
        util.write_agent_info("http://example.org/components/x/v1")


def test_write_agent_info_allows_multiple_agents_for_same_build(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    build_uri = "http://example.org/builds/abc123"

    util.write_agent_info("http://example.org/components/x/v1", build_uri=build_uri)
    util.write_agent_info("http://example.org/components/y/v1", build_uri=build_uri)

    assert util.app.state.build_uri == build_uri
    written = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "<http://example.org/components/x/v1>" in written
    assert "<http://example.org/components/y/v1>" in written


def test_write_agent_info_fails_on_different_build_uri(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")

    util.write_agent_info("http://example.org/components/x/v1", build_uri="http://example.org/builds/abc123")

    with pytest.raises(ValueError, match="one build uri"):
        util.write_agent_info("http://example.org/components/y/v1", build_uri="http://example.org/builds/def456")
    # the rejected call did not write anything
    written = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "components/y/v1" not in written


def test_write_agent_info_stores_env_config_and_build_uri(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    build_uri = "http://example.org/builds/abc123"

    util.write_agent_info("http://example.org/components/x/v1", build_uri=build_uri)

    statements = "\n".join(call.args[0] for call in _helpers.update.call_args_list)

    # the config records both its content hash and the build it was seen in
    assert "ext:configHash " in statements
    assert "ext:hasBuild <http://example.org/builds/abc123>" in statements
    # env vars are written as config parts under their variable name
    assert "ext:configPath " + _escape_helpers.sparql_escape_string("MODEL_NAME") in statements
    assert "mistral-medium-3.5" in statements
    # the compose file is no longer included
    assert "docker-compose.yml:service" not in statements


def test_config_hash_is_stable_for_identical_config(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME,THRESHOLD")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    monkeypatch.setenv("THRESHOLD", "0.9")

    def written_hash():
        statements = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
        return next(line for line in statements.splitlines() if "ext:configHash" in line)

    util.write_agent_info("http://example.org/components/x/v1", build_uri="http://example.org/builds/abc123")
    first = written_hash()

    # a second service start with the same config must look up the same hash
    util.app.state.config_uri = None
    util.app.state.agent_uris = {}
    _helpers.update.reset_mock()
    util.write_agent_info("http://example.org/components/x/v1", build_uri="http://example.org/builds/abc123")

    assert written_hash() == first


def test_config_hash_includes_build_uri(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    config = util.fetch_config()

    hash_a = util.get_config_hash("http://example.org/builds/abc123", config)
    hash_b = util.get_config_hash("http://example.org/builds/def456", config)

    # identical config in another build gets its own identity
    assert hash_a != hash_b
    # and the same build and config always hashes the same
    assert hash_a == util.get_config_hash("http://example.org/builds/abc123", config)


def test_write_agent_info_stores_new_config_for_same_content_in_new_build(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")

    util.write_agent_info("http://example.org/components/x/v1", build_uri="http://example.org/builds/abc123")
    first_lookup = _helpers.query.call_args_list[0].args[0]

    # simulate a restart in another build, nothing exists for that hash yet
    util.app.state.config_uri = None
    util.app.state.agent_uris = {}
    util.app.state.build_uri = None
    _helpers.update.reset_mock()
    util.write_agent_info("http://example.org/components/x/v1", build_uri="http://example.org/builds/def456")

    # the lookup is by a different hash, so a new config is written
    second_lookup = _helpers.query.call_args_list[-2].args[0]
    assert first_lookup != second_lookup
    written = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "ext:AgentConfig" in written
    assert "ext:hasBuild <http://example.org/builds/def456>" in written


def test_write_agent_info_reuses_existing_config_for_same_hash(monkeypatch):
    monkeypatch.setenv("CONFIG_ENV_VARS", "MODEL_NAME")
    monkeypatch.setenv("MODEL_NAME", "mistral-medium-3.5")
    existing_uri = "http://lblod.data.gift/id/configurations/existing"
    _helpers.query.side_effect = [
        {"results": {"bindings": [{"agent_config": {"value": existing_uri}}]}},
        _no_agent_result(),
    ]

    util.write_agent_info("http://example.org/components/x/v1", build_uri="http://example.org/builds/abc123")

    lookup = _helpers.query.call_args_list[0].args[0]
    assert "ext:configHash" in lookup
    assert "hasBuild" not in lookup
    # no new config or config parts are written when one exists for this content and build
    written = "\n".join(call.args[0] for call in _helpers.update.call_args_list)
    assert "ext:AgentConfig" not in written
    assert "ext:ConfigPart" not in written
