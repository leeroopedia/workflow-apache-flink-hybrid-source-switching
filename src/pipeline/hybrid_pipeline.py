"""
Pipeline orchestration for hybrid source switching.

Assembles a complete Flink streaming pipeline using HybridSource, wiring
together the source chain, watermark strategy, transformations, and sink.

This module implements the full 5-step workflow:
    1. Define Source Chain (HybridSource.builder)
    2. Initialize First Source (createEnumerator / createReader)
    3. Process Current Source (pollNext / SourceReaderFinishedEvent)
    4. Switch to Next Source (SwitchSourceEvent / switchEnumerator)
    5. Handle Checkpoints Across Sources (HybridSourceEnumeratorState)

Steps 2-5 are handled automatically by Flink's runtime once the
HybridSource is attached to the execution environment.

Source: flink-connector-base/.../hybrid/HybridSource.java
"""

import logging
from typing import Any, Dict, List, Optional

import yaml
from pyflink.common import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.checkpoint_config import CheckpointingMode

from src.sources.hybrid_source_builder import HybridSourceChainBuilder
from src.sources.source_factory import SourceChainFactory

logger = logging.getLogger(__name__)


class HybridSourcePipeline:
    """Orchestrates a Flink pipeline with hybrid source switching.

    Reads pipeline configuration, constructs the HybridSource chain,
    configures checkpointing, attaches transformations, and executes
    the pipeline.

    Args:
        config_path: Path to the YAML pipeline configuration file.
    """

    def __init__(self, config_path: str) -> None:
        self.config_path = config_path
        self.config = self._load_config(config_path)
        self.env: Optional[StreamExecutionEnvironment] = None

    @staticmethod
    def _load_config(path: str) -> Dict[str, Any]:
        """Load and validate pipeline configuration from YAML.

        Args:
            path: Path to the YAML config file.

        Returns:
            Parsed configuration dictionary.

        Raises:
            FileNotFoundError: If the config file doesn't exist.
            ValueError: If required keys are missing.
        """
        with open(path, "r") as f:
            config = yaml.safe_load(f)

        required_keys = ["pipeline", "sources", "checkpointing"]
        for key in required_keys:
            if key not in config:
                raise ValueError(f"Missing required config key: '{key}'")

        if len(config["sources"]) < 2:
            raise ValueError("At least 2 sources are required for a hybrid source chain")

        return config

    def _configure_environment(self) -> StreamExecutionEnvironment:
        """Create and configure the Flink execution environment.

        Sets parallelism, checkpointing mode, and checkpoint intervals
        based on the pipeline configuration.

        Returns:
            Configured StreamExecutionEnvironment.
        """
        env = StreamExecutionEnvironment.get_execution_environment()

        pipeline_config = self.config["pipeline"]
        env.set_parallelism(pipeline_config.get("parallelism", 1))

        cp_config = self.config["checkpointing"]
        if cp_config.get("enabled", True):
            mode = (
                CheckpointingMode.EXACTLY_ONCE
                if cp_config.get("mode", "EXACTLY_ONCE") == "EXACTLY_ONCE"
                else CheckpointingMode.AT_LEAST_ONCE
            )
            env.enable_checkpointing(cp_config.get("interval_ms", 30000), mode)

            cp = env.get_checkpoint_config()
            cp.set_min_pause_between_checkpoints(cp_config.get("min_pause_ms", 5000))
            cp.set_checkpoint_timeout(cp_config.get("timeout_ms", 60000))

        logger.info(
            "Configured environment: parallelism=%d, checkpointing=%s",
            pipeline_config.get("parallelism", 1),
            cp_config.get("enabled", True),
        )
        return env

    def _build_source_chain(self) -> Any:
        """Build the HybridSource from the configured source chain.

        Step 1 of the workflow: Define Source Chain.

        Iterates through the sources config, constructs each source using
        SourceChainFactory, and chains them via HybridSourceChainBuilder.

        Returns:
            A configured HybridSource instance.
        """
        builder = HybridSourceChainBuilder()
        sources_config = self.config["sources"]

        for i, source_cfg in enumerate(sources_config):
            source_type = source_cfg["type"]
            source_name = source_cfg.get("name", f"source-{i}")
            inner_config = source_cfg.get("config", {})

            if source_type == "file":
                source = SourceChainFactory.create_file_source(inner_config)
                builder.add_source(source, name=source_name)
            elif source_type == "kafka":
                if inner_config.get("start_offset") == "from_previous":
                    # Use a factory for dynamic position derivation (Step 4)
                    from pyflink.common import Boundedness

                    boundedness_str = source_cfg.get("boundedness", "CONTINUOUS_UNBOUNDED")
                    boundedness = (
                        Boundedness.BOUNDED
                        if boundedness_str == "BOUNDED"
                        else Boundedness.CONTINUOUS_UNBOUNDED
                    )
                    factory = SourceChainFactory.create_kafka_source_factory(inner_config)
                    builder.add_source_factory(
                        factory=factory,
                        boundedness=boundedness,
                        name=source_name,
                    )
                else:
                    source = SourceChainFactory.create_kafka_source(inner_config)
                    builder.add_source(source, name=source_name)
            else:
                raise ValueError(f"Unknown source type: '{source_type}'")

            logger.info("Configured source %d: type=%s, name=%s", i, source_type, source_name)

        return builder.build()

    def build(self) -> StreamExecutionEnvironment:
        """Assemble the full pipeline without executing.

        Constructs the execution environment, builds the hybrid source,
        attaches it to a DataStream, and configures the sink.

        Steps 2-5 (Initialize, Process, Switch, Checkpoint) are handled
        by the Flink runtime once the HybridSource is attached:
          - Step 2: Runtime calls createEnumerator() and createReader()
          - Step 3: Readers call pollNext() until END_OF_INPUT
          - Step 4: Enumerator switches via SwitchSourceEvent
          - Step 5: Checkpoints wrap state in HybridSourceEnumeratorState

        Returns:
            The configured StreamExecutionEnvironment, ready for execute().
        """
        self.env = self._configure_environment()
        hybrid_source = self._build_source_chain()

        # Attach the hybrid source to the environment
        stream = self.env.from_source(
            source=hybrid_source,
            watermark_strategy=WatermarkStrategy.no_watermarks(),
            source_name=self.config["pipeline"].get("name", "hybrid-source"),
        )

        # Apply sink based on configuration
        sink_config = self.config.get("sink", {"type": "print"})
        if sink_config["type"] == "print":
            stream.print()
        else:
            logger.warning("Unknown sink type '%s', defaulting to print", sink_config["type"])
            stream.print()

        logger.info("Pipeline assembled successfully")
        return self.env

    def execute(self) -> None:
        """Build and execute the pipeline.

        This is the main entry point for running the hybrid source
        switching workflow end-to-end.
        """
        if self.env is None:
            self.build()

        pipeline_name = self.config["pipeline"].get("name", "hybrid-source-pipeline")
        logger.info("Executing pipeline: %s", pipeline_name)
        self.env.execute(pipeline_name)
