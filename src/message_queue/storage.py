"""Persistent storage: append-only segment logs, compaction, and checkpointing."""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from message_queue.partition import Message


@dataclass
class LogSegment:
    """A single segment file in the append-only log."""

    base_offset: int
    path: Path
    max_size_bytes: int = 10 * 1024 * 1024  # 10 MB
    _current_size: int = 0
    _message_count: int = 0

    @property
    def is_full(self) -> bool:
        return self._current_size >= self.max_size_bytes

    @property
    def message_count(self) -> int:
        return self._message_count


class SegmentLog:
    """Append-only, segmented log backed by the filesystem.

    Messages are serialised as newline-delimited JSON.  When a segment exceeds
    *max_segment_bytes* a new segment is rolled.
    """

    def __init__(
        self,
        log_dir: str | Path,
        max_segment_bytes: int = 10 * 1024 * 1024,
    ) -> None:
        self.log_dir = Path(log_dir)
        self.max_segment_bytes = max_segment_bytes
        self._segments: list[LogSegment] = []
        self._next_offset: int = 0
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self._load_existing_segments()
        if not self._segments:
            self._roll_segment()

    # ------------------------------------------------------------------

    def _load_existing_segments(self) -> None:
        """Load segment metadata from disk."""
        seg_files = sorted(self.log_dir.glob("segment-*.log"))
        for seg_file in seg_files:
            base = int(seg_file.stem.split("-")[1])
            size = seg_file.stat().st_size
            count = sum(1 for _ in open(seg_file))
            seg = LogSegment(
                base_offset=base,
                path=seg_file,
                max_size_bytes=self.max_segment_bytes,
            )
            seg._current_size = size
            seg._message_count = count
            self._segments.append(seg)
            self._next_offset = base + count

    def _roll_segment(self) -> LogSegment:
        seg_path = self.log_dir / f"segment-{self._next_offset:012d}.log"
        seg = LogSegment(
            base_offset=self._next_offset,
            path=seg_path,
            max_size_bytes=self.max_segment_bytes,
        )
        self._segments.append(seg)
        return seg

    @property
    def active_segment(self) -> LogSegment:
        return self._segments[-1]

    def append(self, message: Message) -> int:
        """Append a message and return its offset."""
        if self.active_segment.is_full:
            self._roll_segment()

        seg = self.active_segment
        message.offset = self._next_offset
        line = json.dumps(message.to_dict()) + "\n"
        line_bytes = line.encode("utf-8")
        with open(seg.path, "a") as f:
            f.write(line)
        seg._current_size += len(line_bytes)
        seg._message_count += 1
        self._next_offset += 1
        return message.offset

    def read(self, offset: int, max_messages: int = 100) -> list[dict[str, Any]]:
        """Read up to *max_messages* starting from *offset*."""
        results: list[dict[str, Any]] = []
        for seg in self._segments:
            if seg.base_offset + seg.message_count <= offset:
                continue
            local_start = max(0, offset - seg.base_offset)
            with open(seg.path) as f:
                for idx, line in enumerate(f):
                    if idx < local_start:
                        continue
                    if len(results) >= max_messages:
                        return results
                    results.append(json.loads(line))
            offset = seg.base_offset + seg.message_count
        return results

    @property
    def high_watermark(self) -> int:
        return self._next_offset

    @property
    def segment_count(self) -> int:
        return len(self._segments)


class LogCompactor:
    """Compacts a segment log by retaining only the latest value per key."""

    def compact(self, segment_log: SegmentLog) -> int:
        """Compact in-place and return the number of messages removed."""
        all_msgs = segment_log.read(0, max_messages=1_000_000)
        latest: dict[str | None, dict[str, Any]] = {}
        for msg in all_msgs:
            latest[msg.get("key")] = msg
        removed = len(all_msgs) - len(latest)
        # Rewrite segments
        if removed > 0:
            for seg in segment_log._segments:
                if seg.path.exists():
                    seg.path.unlink()
            segment_log._segments.clear()
            segment_log._next_offset = 0
            segment_log._roll_segment()
            for msg_dict in latest.values():
                msg = Message(
                    key=msg_dict.get("key"),
                    value=msg_dict.get("value", "").encode("utf-8"),
                    headers=msg_dict.get("headers", {}),
                    timestamp=msg_dict.get("timestamp", 0.0),
                )
                segment_log.append(msg)
        return removed


class CheckpointManager:
    """Persists and restores consumer-group offsets to a JSON file."""

    def __init__(self, checkpoint_path: str | Path) -> None:
        self.checkpoint_path = Path(checkpoint_path)
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)

    def save(self, offsets: dict[tuple[str, str, int], int]) -> None:
        """Persist offsets to disk."""
        serialisable = {
            f"{g}|{t}|{p}": o for (g, t, p), o in offsets.items()
        }
        with open(self.checkpoint_path, "w") as f:
            json.dump(serialisable, f, indent=2)

    def load(self) -> dict[tuple[str, str, int], int]:
        """Load offsets from disk."""
        if not self.checkpoint_path.exists():
            return {}
        with open(self.checkpoint_path) as f:
            raw = json.load(f)
        result: dict[tuple[str, str, int], int] = {}
        for key_str, offset in raw.items():
            parts = key_str.split("|")
            result[(parts[0], parts[1], int(parts[2]))] = offset
        return result
