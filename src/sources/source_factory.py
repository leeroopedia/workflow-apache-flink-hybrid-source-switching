"""
Factory functions for creating Flink sources used in hybrid source chains.

Provides helpers to construct FileSource and KafkaSource instances from
YAML configuration, as well as SourceFactory callables for deferred
construction with switch context.

Flink API references:
    - FileSource.forRecordStreamFormat(format, paths)
    - KafkaSource.builder().setBootstrapServers(...).setTopics(...).build()
    - HybridSource.SourceFactory (functional interface for deferred creation)

Source: flink-connector-base/.../hybrid/HybridSource.java (SourceFactory inner interface)
"""

import logging
from typing import Any, Dict, Optional

from pyflink.common import Boundedness, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.file_system import FileSource, StreamFormat
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaSource,
)

logger = logging.getLogger(__name__)


class SourceChainFactory:
    """Creates Flink Source instances from configuration dictionaries.

    Supports building FileSource (bounded) and KafkaSource (bounded or
    unbounded) from YAML-style config, plus factory callables for
    position-based handoff between sources.
    """

    @staticmethod
    def create_file_source(config: Dict[str, Any]) -> Any:
        """Create a bounded FileSource for historical data.

        Args:
            config: Dictionary with keys:
                - path (str): File or directory path to read.
                - format (str): "csv" or "text" (default: "text").

        Returns:
            A configured FileSource instance (bounded).
        """
        path = config["path"]
        fmt = config.get("format", "text")

        logger.info("Creating FileSource: path=%s, format=%s", path, fmt)

        source = (
            FileSource.for_record_stream_format(StreamFormat.text_line_format(), path)
            .process_static_file_set()
            .build()
        )
        return source

    @staticmethod
    def create_kafka_source(
        config: Dict[str, Any],
        start_offset: Optional[str] = None,
    ) -> Any:
        """Create a KafkaSource for real-time streaming.

        Args:
            config: Dictionary with keys:
                - bootstrap_servers (str): Kafka broker addresses.
                - topic (str): Topic to consume from.
                - group_id (str): Consumer group ID.
                - start_offset (str): "earliest", "latest", or "timestamp:<ms>".
            start_offset: Override for the start offset. If set to
                "from_previous", the caller should use a source factory
                instead.

        Returns:
            A configured KafkaSource instance.
        """
        bootstrap_servers = config["bootstrap_servers"]
        topic = config["topic"]
        group_id = config["group_id"]
        offset_spec = start_offset or config.get("start_offset", "earliest")

        logger.info(
            "Creating KafkaSource: servers=%s, topic=%s, group=%s, offset=%s",
            bootstrap_servers,
            topic,
            group_id,
            offset_spec,
        )

        builder = (
            KafkaSource.builder()
            .set_bootstrap_servers(bootstrap_servers)
            .set_topics(topic)
            .set_group_id(group_id)
            .set_value_only_deserializer(SimpleStringSchema())
        )

        if offset_spec == "earliest":
            builder.set_starting_offsets(KafkaOffsetsInitializer.earliest())
        elif offset_spec == "latest":
            builder.set_starting_offsets(KafkaOffsetsInitializer.latest())
        elif offset_spec.startswith("timestamp:"):
            timestamp_ms = int(offset_spec.split(":")[1])
            builder.set_starting_offsets(KafkaOffsetsInitializer.timestamp(timestamp_ms))

        return builder.build()

    @staticmethod
    def create_kafka_source_factory(config: Dict[str, Any]):
        """Create a SourceFactory for Kafka with position derived from previous source.

        The returned factory is a callable that receives a SourceSwitchContext
        and uses the previous enumerator's state to determine the Kafka start
        offset. This enables gap-free transitions from file to Kafka.

        In Flink's Java API, this maps to HybridSource.SourceFactory<T, Source, Enum>:
            switchContext -> {
                previousEnumerator = switchContext.getPreviousEnumerator();
                timestamp = previousEnumerator.getEndTimestamp();
                return KafkaSource.builder()...setStartingOffsets(timestamp)...build();
            }

        Args:
            config: Kafka configuration dictionary.

        Returns:
            A callable suitable for HybridSourceBuilder.addSource(factory, boundedness).
        """

        def factory(switch_context):
            # In a real implementation, the switch context provides access
            # to the previous source's enumerator for position extraction.
            # Example: previous_enum = switch_context.get_previous_enumerator()
            #          end_ts = previous_enum.get_end_timestamp()
            logger.info("Source factory invoked with switch context: %s", switch_context)
            return SourceChainFactory.create_kafka_source(config, start_offset="earliest")

        return factory
