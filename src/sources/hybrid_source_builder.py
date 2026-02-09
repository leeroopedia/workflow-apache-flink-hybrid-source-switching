"""
Build a HybridSource chain from an ordered list of Flink sources.

The HybridSourceChainBuilder wraps Flink's HybridSource.builder() API,
providing a Pythonic interface for defining sequential source chains
where bounded sources feed into an unbounded tail source.

Flink API reference:
    - HybridSource.builder(firstSource) -> HybridSourceBuilder
    - HybridSourceBuilder.addSource(source) / .addSource(sourceFactory, boundedness)
    - HybridSourceBuilder.build() -> HybridSource

Source: flink-connector-base/.../hybrid/HybridSource.java
"""

import logging
from typing import Any, Callable, List, Optional

from pyflink.common import Boundedness
from pyflink.datastream.connectors.hybrid_source import HybridSource

logger = logging.getLogger(__name__)


class HybridSourceChainBuilder:
    """Builds a HybridSource from an ordered sequence of Flink sources.

    All sources except the last must be bounded. The last source determines
    the overall boundedness of the HybridSource (typically CONTINUOUS_UNBOUNDED
    for backfill-to-streaming pipelines).

    Example:
        >>> builder = HybridSourceChainBuilder()
        >>> builder.add_source(file_source, name="historical-files")
        >>> builder.add_source(kafka_source, name="realtime-kafka")
        >>> hybrid_source = builder.build()

    For dynamic start position derivation between sources, use a source factory:

        >>> builder.add_source_factory(
        ...     factory=lambda switch_ctx: create_kafka_with_offset(switch_ctx),
        ...     boundedness=Boundedness.CONTINUOUS_UNBOUNDED,
        ...     name="kafka-from-file-position"
        ... )
    """

    def __init__(self) -> None:
        self._sources: List[dict] = []

    def add_source(self, source: Any, name: Optional[str] = None) -> "HybridSourceChainBuilder":
        """Add a pre-configured source to the chain.

        Args:
            source: A Flink Source instance. All sources except the last must
                be bounded.
            name: Optional human-readable name for logging.

        Returns:
            self, for method chaining.
        """
        entry = {
            "source": source,
            "factory": None,
            "boundedness": None,
            "name": name or f"source-{len(self._sources)}",
        }
        self._sources.append(entry)
        logger.info("Added source '%s' at index %d", entry["name"], len(self._sources) - 1)
        return self

    def add_source_factory(
        self,
        factory: Callable[[Any], Any],
        boundedness: Boundedness,
        name: Optional[str] = None,
    ) -> "HybridSourceChainBuilder":
        """Add a source via factory for deferred construction with switch context.

        The factory receives a SourceSwitchContext containing the previous
        source's enumerator, allowing dynamic start position derivation
        (e.g., extracting an end timestamp from a file source to set the
        Kafka start offset).

        Args:
            factory: Callable receiving SourceSwitchContext, returning a Source.
            boundedness: The boundedness of the source being added.
            name: Optional human-readable name for logging.

        Returns:
            self, for method chaining.
        """
        entry = {
            "source": None,
            "factory": factory,
            "boundedness": boundedness,
            "name": name or f"source-factory-{len(self._sources)}",
        }
        self._sources.append(entry)
        logger.info(
            "Added source factory '%s' at index %d (boundedness=%s)",
            entry["name"],
            len(self._sources) - 1,
            boundedness,
        )
        return self

    def build(self) -> HybridSource:
        """Build the HybridSource from the configured source chain.

        Returns:
            A configured HybridSource ready to be used in a Flink pipeline.

        Raises:
            ValueError: If fewer than 2 sources are configured, or if any
                non-final source is unbounded.
        """
        if len(self._sources) < 2:
            raise ValueError(
                f"HybridSource requires at least 2 sources, got {len(self._sources)}. "
                "Use a regular source if only one is needed."
            )

        # Validate boundedness: all sources except the last must be bounded
        for i, entry in enumerate(self._sources[:-1]):
            src = entry["source"]
            if src is not None and src.get_boundedness() != Boundedness.BOUNDED:
                raise ValueError(
                    f"Source '{entry['name']}' at index {i} must be BOUNDED. "
                    "Only the final source may be CONTINUOUS_UNBOUNDED."
                )

        # Build the chain using HybridSource.builder()
        first_entry = self._sources[0]
        builder = HybridSource.builder(first_entry["source"])
        logger.info("Initialized HybridSource chain with '%s'", first_entry["name"])

        for entry in self._sources[1:]:
            if entry["factory"] is not None:
                builder.add_source(entry["factory"], entry["boundedness"])
                logger.info("Added factory source '%s'", entry["name"])
            else:
                builder.add_source(entry["source"])
                logger.info("Added source '%s'", entry["name"])

        hybrid_source = builder.build()
        logger.info(
            "Built HybridSource with %d sources. Overall boundedness: %s",
            len(self._sources),
            hybrid_source.get_boundedness(),
        )
        return hybrid_source

    @property
    def source_count(self) -> int:
        """Number of sources in the chain."""
        return len(self._sources)

    @property
    def source_names(self) -> List[str]:
        """Names of sources in chain order."""
        return [s["name"] for s in self._sources]
