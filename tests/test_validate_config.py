"""Tests for configuration validation."""

import os
import tempfile

import yaml

# Add project root to path
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.validate_config import validate_config


def _write_config(config: dict) -> str:
    """Write config dict to a temporary YAML file and return its path."""
    fd, path = tempfile.mkstemp(suffix=".yaml")
    with os.fdopen(fd, "w") as f:
        yaml.dump(config, f)
    return path


def _valid_config() -> dict:
    """Return a minimal valid configuration."""
    return {
        "pipeline": {"name": "test-pipeline", "parallelism": 2},
        "checkpointing": {"enabled": True, "interval_ms": 30000, "mode": "EXACTLY_ONCE"},
        "sources": [
            {
                "type": "file",
                "name": "file-source",
                "boundedness": "BOUNDED",
                "config": {"path": "/data/input"},
            },
            {
                "type": "kafka",
                "name": "kafka-source",
                "boundedness": "CONTINUOUS_UNBOUNDED",
                "config": {
                    "bootstrap_servers": "localhost:9092",
                    "topic": "events",
                    "group_id": "test-group",
                },
            },
        ],
    }


def test_valid_config():
    path = _write_config(_valid_config())
    try:
        assert validate_config(path) is True
    finally:
        os.unlink(path)


def test_missing_sources_key():
    config = _valid_config()
    del config["sources"]
    path = _write_config(config)
    try:
        assert validate_config(path) is False
    finally:
        os.unlink(path)


def test_single_source_rejected():
    config = _valid_config()
    config["sources"] = config["sources"][:1]
    path = _write_config(config)
    try:
        assert validate_config(path) is False
    finally:
        os.unlink(path)


def test_non_final_unbounded_rejected():
    config = _valid_config()
    config["sources"][0]["boundedness"] = "CONTINUOUS_UNBOUNDED"
    path = _write_config(config)
    try:
        assert validate_config(path) is False
    finally:
        os.unlink(path)


def test_missing_kafka_config_fields():
    config = _valid_config()
    del config["sources"][1]["config"]["bootstrap_servers"]
    path = _write_config(config)
    try:
        assert validate_config(path) is False
    finally:
        os.unlink(path)


def test_missing_file_path():
    config = _valid_config()
    del config["sources"][0]["config"]["path"]
    path = _write_config(config)
    try:
        assert validate_config(path) is False
    finally:
        os.unlink(path)


def test_invalid_checkpoint_interval():
    config = _valid_config()
    config["checkpointing"]["interval_ms"] = 100
    path = _write_config(config)
    try:
        assert validate_config(path) is False
    finally:
        os.unlink(path)


def test_file_not_found():
    assert validate_config("/nonexistent/config.yaml") is False


def test_three_source_chain():
    config = _valid_config()
    config["sources"].insert(
        1,
        {
            "type": "file",
            "name": "second-file-source",
            "boundedness": "BOUNDED",
            "config": {"path": "/data/additional"},
        },
    )
    path = _write_config(config)
    try:
        assert validate_config(path) is True
    finally:
        os.unlink(path)
