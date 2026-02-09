#!/usr/bin/env python3
"""
Run the Hybrid Source Switching pipeline.

Executes a Flink pipeline that chains multiple sources sequentially using
HybridSource. Typically used for backfill scenarios: first reading
historical data from a bounded source (e.g., files), then switching to
an unbounded source (e.g., Kafka) for real-time processing.

Usage:
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.pipeline.hybrid_pipeline import HybridSourcePipeline

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/pipeline_config.yaml",
        help="Path to pipeline configuration YAML file (default: config/pipeline_config.yaml)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build the pipeline without executing (validate configuration only)",
    )
    args = parser.parse_args()

    config_path = Path(args.config)
    if not config_path.exists():
        logger.error("Config file not found: %s", config_path)
        sys.exit(1)

    logger.info("Loading pipeline config from: %s", config_path)
    pipeline = HybridSourcePipeline(str(config_path))

    if args.dry_run:
        pipeline.build()
        logger.info("Dry run complete. Pipeline configuration is valid.")
        return

    logger.info("Starting Hybrid Source Switching pipeline...")
    pipeline.execute()
    logger.info("Pipeline completed successfully.")


if __name__ == "__main__":
    main()
