"""
Event types used in hybrid source coordination.

These classes mirror the events in Flink's hybrid source internals:

- SourceReaderFinishedEvent: Sent from HybridSourceReader to the
  HybridSourceSplitEnumerator when a reader finishes all splits for the
  current source. The enumerator waits for all readers to finish before
  initiating a source switch.

- SwitchSourceEvent: Sent from HybridSourceSplitEnumerator to all
  HybridSourceReaders to transition them to the next source in the chain.
  Contains the new source index and the Source instance.

Source files:
    - SourceReaderFinishedEvent.java (L27-49)
    - SwitchSourceEvent.java (L28-62)
"""

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class SourceReaderFinishedEvent:
    """Signals that a reader has consumed all input for a source.

    Sent from HybridSourceReader to the coordinator (HybridSourceSplitEnumerator)
    when the underlying reader returns END_OF_INPUT. The enumerator tracks
    finished readers and switches to the next source once all readers report
    completion.

    Attributes:
        source_index: The index of the completed source in the chain.
    """

    source_index: int

    def __str__(self) -> str:
        return f"SourceReaderFinishedEvent{{sourceIndex={self.source_index}}}"


@dataclass(frozen=True)
class SwitchSourceEvent:
    """Instructs readers to transition to a new source.

    Broadcast from HybridSourceSplitEnumerator to all HybridSourceReaders
    after all readers finish the current source. Each reader creates a new
    underlying reader for the specified source and begins processing its
    splits.

    Attributes:
        source_index: The index of the new source to activate.
        source: The Flink Source instance for the new source.
        is_final_source: Whether this is the last source in the chain.
            If True, the reader will propagate END_OF_INPUT when done.
    """

    source_index: int
    source: Any
    is_final_source: bool

    def __str__(self) -> str:
        return (
            f"SwitchSourceEvent{{sourceIndex={self.source_index}, "
            f"finalSource={self.is_final_source}}}"
        )
