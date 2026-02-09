"""Tests for event types used in hybrid source coordination."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.events.source_events import SourceReaderFinishedEvent, SwitchSourceEvent


def test_source_reader_finished_event():
    event = SourceReaderFinishedEvent(source_index=2)
    assert event.source_index == 2
    assert "sourceIndex=2" in str(event)


def test_switch_source_event():
    event = SwitchSourceEvent(source_index=1, source="mock-source", is_final_source=False)
    assert event.source_index == 1
    assert event.source == "mock-source"
    assert event.is_final_source is False
    assert "sourceIndex=1" in str(event)
    assert "finalSource=False" in str(event)


def test_switch_source_event_final():
    event = SwitchSourceEvent(source_index=3, source="kafka", is_final_source=True)
    assert event.is_final_source is True
    assert "finalSource=True" in str(event)


def test_events_are_immutable():
    event = SourceReaderFinishedEvent(source_index=0)
    try:
        event.source_index = 5
        assert False, "Should not allow mutation"
    except AttributeError:
        pass
