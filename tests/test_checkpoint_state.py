"""Tests for checkpoint state structures."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.state.checkpoint_state import (
    HybridSourceEnumeratorState,
    HybridSourceSplit,
    SourceSwitchCheckpoint,
)


def test_enumerator_state():
    state = HybridSourceEnumeratorState(
        current_source_index=1,
        wrapped_state_bytes=b"\x00\x01\x02",
        wrapped_state_serializer_version=2,
    )
    assert state.current_source_index == 1
    assert state.wrapped_state_bytes == b"\x00\x01\x02"
    assert state.wrapped_state_serializer_version == 2
    assert "sourceIndex=1" in str(state)
    assert "3B" in str(state)


def test_hybrid_source_split():
    split = HybridSourceSplit(
        source_index=0,
        wrapped_split_bytes=b"\xff",
        wrapped_split_serializer_version=1,
        split_id="split-42",
    )
    assert split.source_index == 0
    assert split.split_id == "split-42"
    assert "sourceIndex=0" in str(split)
    assert "split-42" in str(split)


def test_source_switch_checkpoint_not_final():
    state = HybridSourceEnumeratorState(current_source_index=0)
    checkpoint = SourceSwitchCheckpoint(
        enumerator_state=state,
        source_chain_length=3,
    )
    assert checkpoint.is_final_source is False
    assert checkpoint.recovery_source_index == 0


def test_source_switch_checkpoint_final():
    state = HybridSourceEnumeratorState(current_source_index=2)
    checkpoint = SourceSwitchCheckpoint(
        enumerator_state=state,
        source_chain_length=3,
    )
    assert checkpoint.is_final_source is True
    assert checkpoint.recovery_source_index == 2


def test_source_switch_checkpoint_with_pending_splits():
    state = HybridSourceEnumeratorState(current_source_index=1)
    splits = [
        HybridSourceSplit(source_index=0, split_id="s0"),
        HybridSourceSplit(source_index=1, split_id="s1"),
    ]
    checkpoint = SourceSwitchCheckpoint(
        enumerator_state=state,
        pending_splits=splits,
        source_chain_length=2,
    )
    assert len(checkpoint.pending_splits) == 2
    assert checkpoint.is_final_source is True
