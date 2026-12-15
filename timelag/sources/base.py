"""Common interface for offset sources."""

from __future__ import annotations

from typing import Protocol

TopicPartition = tuple[str, int]  # (topic, partition)
GroupTopicPartition = tuple[str, str, int]  # (group, topic, partition)


class SourceError(Exception):
    """A refresh failed. The previous snapshot is kept; the message is safe to log."""


class OffsetSource(Protocol):
    """Provides one consistent snapshot of offsets per collection cycle.

    The collector calls :meth:`refresh` once per cycle, then reads the three
    accessors, which return data from that same refresh. If ``refresh`` raises
    :class:`SourceError`, the accessors keep returning the previous snapshot.

    All offsets use high-watermark semantics: ``latest_offsets`` is the next
    offset to be written and ``committed_offsets`` is the next offset the group
    will read, so a caught-up group has ``committed == latest``.
    """

    name: str
    """Short label for exporter health metrics, e.g. ``"metrics"`` or ``"kafka"``."""

    def refresh(self) -> None: ...

    def latest_offsets(self) -> dict[TopicPartition, int]: ...

    def committed_offsets(self) -> dict[GroupTopicPartition, int]: ...

    def active_consumers(self) -> dict[str, int]:
        """Group -> consumer count. A group missing from the dict is *unknown*, not 0."""
        ...

    def close(self) -> None: ...
