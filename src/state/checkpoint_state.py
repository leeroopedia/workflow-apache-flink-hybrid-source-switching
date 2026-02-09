"""
Checkpoint state management for hybrid source switching.

Describes the state structures that maintain consistency across source
boundaries during Flink checkpoints:

- HybridSourceEnumeratorState: Wraps the current source index and the
  underlying enumerator's serialized state. On recovery, the HybridSource
  restores the enumerator at the correct source index.

- HybridSourceSplit: Wraps an underlying source split with its source
  index, enabling correct deserialization during recovery when splits
  from different sources coexist.

Source files:
    - HybridSourceEnumeratorState.java (L22-45)
    - HybridSourceSplit.java (L31-127)
    - HybridSourceEnumeratorStateSerializer.java (L30-79)
    - HybridSourceSplitSerializer.java (L30-73)
"""

from dataclasses import dataclass, field
from typing import List, Optional


@dataclass
class HybridSourceEnumeratorState:
    """Checkpointed state of the HybridSourceSplitEnumerator.

    Captures which source is currently active and the underlying
    enumerator's serialized state, enabling recovery at the exact
    source boundary.

    Attributes:
        current_source_index: Index of the active source in the chain.
        wrapped_state_bytes: Serialized state of the underlying enumerator.
        wrapped_state_serializer_version: Serializer version for the
            underlying state, used for backward-compatible deserialization.
    """

    current_source_index: int
    wrapped_state_bytes: bytes = field(default=b"", repr=False)
    wrapped_state_serializer_version: int = 0

    def __str__(self) -> str:
        return (
            f"HybridSourceEnumeratorState{{"
            f"sourceIndex={self.current_source_index}, "
            f"stateSize={len(self.wrapped_state_bytes)}B}}"
        )


@dataclass
class HybridSourceSplit:
    """Wraps an underlying source split with source chain metadata.

    Each split carries its source index so that during recovery, splits
    from different sources can be correctly deserialized using the
    appropriate source's split serializer.

    Attributes:
        source_index: Index of the source that produced this split.
        wrapped_split_bytes: Serialized bytes of the underlying split.
        wrapped_split_serializer_version: Serializer version for the
            underlying split format.
        split_id: Unique identifier for this split.
    """

    source_index: int
    wrapped_split_bytes: bytes = field(default=b"", repr=False)
    wrapped_split_serializer_version: int = 0
    split_id: str = ""

    def __str__(self) -> str:
        return (
            f"HybridSourceSplit{{"
            f"sourceIndex={self.source_index}, "
            f"splitId={self.split_id}}}"
        )


@dataclass
class SourceSwitchCheckpoint:
    """Aggregated checkpoint state for the entire hybrid source.

    Combines the enumerator state with any pending splits that have
    not yet been fully processed, enabling full recovery of the
    source chain.

    Attributes:
        enumerator_state: The enumerator's checkpoint state.
        pending_splits: Splits awaiting assignment or completion.
        source_chain_length: Total number of sources in the chain.
    """

    enumerator_state: HybridSourceEnumeratorState
    pending_splits: List[HybridSourceSplit] = field(default_factory=list)
    source_chain_length: int = 0

    @property
    def is_final_source(self) -> bool:
        """Whether the checkpoint is at the last source in the chain."""
        return (
            self.enumerator_state.current_source_index >= self.source_chain_length - 1
        )

    @property
    def recovery_source_index(self) -> int:
        """The source index to resume from on recovery."""
        return self.enumerator_state.current_source_index
