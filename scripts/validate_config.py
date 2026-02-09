#!/usr/bin/env python3
"""
Validate pipeline configuration without running Flink.

Checks configuration file syntax, required fields, source chain
consistency (boundedness constraints), and checkpoint settings.

Usage:
    python scripts/validate_config.py --config config/pipeline_config.yaml
    python scripts/validate_config.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def validate_config(config_path: str) -> bool:
    """Validate the pipeline configuration file.

    Args:
        config_path: Path to the YAML config file.

    Returns:
        True if configuration is valid, False otherwise.
    """
    errors = []

    # Load YAML
    try:
        with open(config_path, "r") as f:
            config = yaml.safe_load(f)
    except yaml.YAMLError as e:
        logger.error("YAML parse error: %s", e)
        return False
    except FileNotFoundError:
        logger.error("Config file not found: %s", config_path)
        return False

    # Check required top-level keys
    for key in ["pipeline", "sources", "checkpointing"]:
        if key not in config:
            errors.append(f"Missing required top-level key: '{key}'")

    if errors:
        for err in errors:
            logger.error(err)
        return False

    # Validate pipeline section
    pipeline = config["pipeline"]
    if "name" not in pipeline:
        errors.append("pipeline.name is required")
    parallelism = pipeline.get("parallelism", 1)
    if not isinstance(parallelism, int) or parallelism < 1:
        errors.append(f"pipeline.parallelism must be a positive integer, got: {parallelism}")

    # Validate sources
    sources = config["sources"]
    if len(sources) < 2:
        errors.append(f"At least 2 sources required for HybridSource, got {len(sources)}")

    valid_types = {"file", "kafka"}
    valid_boundedness = {"BOUNDED", "CONTINUOUS_UNBOUNDED"}

    for i, src in enumerate(sources):
        prefix = f"sources[{i}]"

        if "type" not in src:
            errors.append(f"{prefix}: 'type' is required")
        elif src["type"] not in valid_types:
            errors.append(f"{prefix}: unknown type '{src['type']}', expected one of {valid_types}")

        if "boundedness" not in src:
            errors.append(f"{prefix}: 'boundedness' is required")
        elif src["boundedness"] not in valid_boundedness:
            errors.append(
                f"{prefix}: invalid boundedness '{src['boundedness']}', "
                f"expected one of {valid_boundedness}"
            )

        # All sources except the last must be bounded
        if i < len(sources) - 1:
            if src.get("boundedness") != "BOUNDED":
                errors.append(
                    f"{prefix}: non-final source must be BOUNDED, "
                    f"got '{src.get('boundedness')}'"
                )

        # Validate source-specific config
        src_config = src.get("config", {})
        if src.get("type") == "file":
            if "path" not in src_config:
                errors.append(f"{prefix}.config: 'path' is required for file sources")
        elif src.get("type") == "kafka":
            for key in ["bootstrap_servers", "topic", "group_id"]:
                if key not in src_config:
                    errors.append(f"{prefix}.config: '{key}' is required for kafka sources")

    # Validate checkpointing
    cp = config["checkpointing"]
    interval = cp.get("interval_ms", 30000)
    if not isinstance(interval, int) or interval < 1000:
        errors.append(
            f"checkpointing.interval_ms must be >= 1000ms, got: {interval}"
        )

    mode = cp.get("mode", "EXACTLY_ONCE")
    if mode not in ("EXACTLY_ONCE", "AT_LEAST_ONCE"):
        errors.append(f"checkpointing.mode must be EXACTLY_ONCE or AT_LEAST_ONCE, got: {mode}")

    # Report results
    if errors:
        logger.error("Configuration validation failed with %d error(s):", len(errors))
        for err in errors:
            logger.error("  - %s", err)
        return False

    logger.info("Configuration is valid.")
    logger.info("  Pipeline: %s", pipeline.get("name"))
    logger.info("  Parallelism: %d", pipeline.get("parallelism", 1))
    logger.info("  Sources: %d", len(sources))
    for i, src in enumerate(sources):
        logger.info(
            "    [%d] %s (%s, %s)",
            i,
            src.get("name", "unnamed"),
            src["type"],
            src["boundedness"],
        )
    logger.info("  Checkpointing: interval=%dms, mode=%s", interval, mode)
    return True


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/pipeline_config.yaml",
        help="Path to pipeline configuration YAML file",
    )
    args = parser.parse_args()

    valid = validate_config(args.config)
    sys.exit(0 if valid else 1)


if __name__ == "__main__":
    main()
