from __future__ import annotations

import collections
import datetime
import logging
import threading
from typing import Deque, Dict, List, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict, Field

from . import events as E
from .models import Pass, PassStatus

logger = logging.getLogger("groundstation.view")

LOG_TAIL_CAPACITY = 500
DECODER_LOG_TAIL_CAPACITY = 200
COMPLETED_TRANSFERS_CAPACITY = 50


class TransferView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str
    source_path: str
    destination_path: str
    label: str | None = None
    copied: int = 0
    total: int = 0
    progress: float = 0.0  # 0..100
    rate_bps: float = 0.0  # smoothed bytes/s


class QueuedTransferView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str
    source_path: str
    label: str | None = None


class CompletedTransferView(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_id: str
    source_path: str
    label: str | None = None
    status: str  # "ok" | "fail"
    ts: datetime.datetime
    size: int = 0
    avg_bps: float = 0.0


class LogLine(BaseModel):
    model_config = ConfigDict(extra="forbid")

    level: str
    logger: str
    message: str
    ts: datetime.datetime


class DecoderLogLine(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pass_id: str
    decoder_index: int
    line: str
    ts: datetime.datetime


class DecodingNow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pass_id: str
    decoder_index: int
    decoder_name: str | None = None


class GateState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    open: bool = True
    reason: str = ""


class ViewSnapshot(BaseModel):
    """Everything a fresh UI client needs to render the current state."""

    model_config = ConfigDict(extra="forbid")

    passes: List[Pass] = Field(default_factory=list)
    recording: str | None = None
    decoding: DecodingNow | None = None
    last_decoding: DecodingNow | None = None
    decoding_ended_at: datetime.datetime | None = None
    pending_decoders: int = 0
    active_transfers: List[TransferView] = Field(default_factory=list)
    queued_transfers: List[QueuedTransferView] = Field(default_factory=list)
    completed_transfers: List[CompletedTransferView] = Field(default_factory=list)
    main_log: List[LogLine] = Field(default_factory=list)
    decoder_log: List[DecoderLogLine] = Field(default_factory=list)
    gate: GateState = Field(default_factory=GateState)


class ViewModel:
    """Event-driven view state. Shared by the TUI and the Web UI so both
    render from the same source of truth.

    The Rich Live renderer reads this from a background thread while the
    asyncio view subscriber mutates it. A threading lock serialises both.
    """

    def __init__(self) -> None:
        self.passes: List[Pass] = []
        self.recording_pass_id: Optional[str] = None
        self.decoding: Optional[DecodingNow] = None
        self.last_decoding: Optional[DecodingNow] = None
        self.decoding_ended_at: Optional[datetime.datetime] = None
        self.decoders_pending: Set[Tuple[str, int]] = set()
        self.active_transfers: Dict[str, TransferView] = {}
        self.queued_transfers: Dict[str, QueuedTransferView] = {}
        self.completed_transfers: Deque[CompletedTransferView] = collections.deque(
            maxlen=COMPLETED_TRANSFERS_CAPACITY
        )
        self.main_log: Deque[LogLine] = collections.deque(maxlen=LOG_TAIL_CAPACITY)
        self.decoder_log: Deque[DecoderLogLine] = collections.deque(
            maxlen=DECODER_LOG_TAIL_CAPACITY
        )
        self.gate = GateState()
        self.lock = threading.RLock()

    def apply(self, event: E.Event) -> None:
        with self.lock:
            self._apply_locked(event)

    def _apply_locked(self, event: E.Event) -> None:
        if isinstance(event, E.PassesTableChanged):
            self.passes = [p.model_copy() for p in event.passes]
        elif isinstance(event, (E.PassPredicted, E.PassUpcoming, E.PassStarted, E.PassEnded)):
            self._upsert_pass(event.pass_)
        elif isinstance(event, E.PassStatusChanged):
            self._update_pass_status(event.pass_id, event.status, event.reason)
        elif isinstance(event, E.RecordingStarted):
            # Recording start triggers a kill of any active decoder. Mark it as
            # ended now (rather than waiting for cleanup-induced DecodeFailed,
            # which is delayed by however long the container takes to die).
            if self.decoding is not None:
                self._mark_decoding_ended()
            self.recording_pass_id = event.pass_id
        elif isinstance(event, (E.RecordingCompleted, E.RecordingFailed)):
            if self.recording_pass_id == event.pass_id:
                self.recording_pass_id = None
        elif isinstance(event, E.PassUploadsChanged):
            for p in self.passes:
                if p.id == event.pass_id:
                    p.uploads = [u.model_copy() for u in event.uploads]
                    break
        elif isinstance(event, E.PassGoldenChanged):
            for p in self.passes:
                if p.id == event.pass_id:
                    p.golden = event.golden
                    p.signal_bursts = event.signal_bursts
                    break
        elif isinstance(event, E.DecodeQueued):
            self.decoders_pending.add((event.pass_id, event.decoder_index))
        elif isinstance(event, E.DecodeStarted):
            self.decoders_pending.discard((event.pass_id, event.decoder_index))
            self.decoding = DecodingNow(
                pass_id=event.pass_id,
                decoder_index=event.decoder_index,
                decoder_name=event.decoder_name,
            )
            self.last_decoding = self.decoding.model_copy()
            self.decoding_ended_at = None
        elif isinstance(event, (E.DecodeCompleted, E.DecodeFailed)):
            self.decoders_pending.discard((event.pass_id, event.decoder_index))
            if self.decoding and self.decoding.pass_id == event.pass_id and self.decoding.decoder_index == event.decoder_index:
                self._mark_decoding_ended()
        elif isinstance(event, E.DecodeLog):
            self.decoder_log.append(
                DecoderLogLine(
                    pass_id=event.pass_id,
                    decoder_index=event.decoder_index,
                    line=event.line,
                    ts=event.ts,
                )
            )
        elif isinstance(event, E.DecodeGateStateChanged):
            self.gate = GateState(open=event.open, reason=event.reason)
        elif isinstance(event, E.TransferQueued):
            req = event.request
            self.queued_transfers[req.id] = QueuedTransferView(
                request_id=req.id,
                source_path=req.source_path,
                label=req.label,
            )
        elif isinstance(event, E.TransferStarted):
            self.queued_transfers.pop(event.request_id, None)
            self.active_transfers[event.request_id] = TransferView(
                request_id=event.request_id,
                source_path=event.source_path,
                destination_path=event.destination_path,
                label=event.label,
                total=0,
            )
        elif isinstance(event, E.TransferProgress):
            existing = self.active_transfers.get(event.request_id)
            progress = (event.copied / event.total * 100) if event.total > 0 else 0.0
            if existing:
                existing.copied = event.copied
                existing.total = event.total
                existing.progress = progress
                existing.rate_bps = event.rate_bps
            else:
                self.active_transfers[event.request_id] = TransferView(
                    request_id=event.request_id,
                    source_path=event.source_path,
                    destination_path="",
                    copied=event.copied,
                    total=event.total,
                    progress=progress,
                    rate_bps=event.rate_bps,
                )
        elif isinstance(event, E.TransferCompleted):
            self.active_transfers.pop(event.request_id, None)
            self.queued_transfers.pop(event.request_id, None)
            self.completed_transfers.append(
                CompletedTransferView(
                    request_id=event.request_id,
                    source_path=event.source_path,
                    label=event.label,
                    status="ok",
                    ts=event.ts,
                    size=event.size,
                    avg_bps=(event.size / event.duration_s) if event.duration_s > 0 else 0.0,
                )
            )
        elif isinstance(event, E.TransferFailed):
            self.active_transfers.pop(event.request_id, None)
            self.queued_transfers.pop(event.request_id, None)
            if not event.will_retry:
                self.completed_transfers.append(
                    CompletedTransferView(
                        request_id=event.request_id,
                        source_path=event.source_path,
                        label=None,
                        status="fail",
                        ts=event.ts,
                    )
                )
        elif isinstance(event, E.LogMessage):
            self.main_log.append(
                LogLine(level=event.level, logger=event.logger, message=event.message, ts=event.ts)
            )

    def snapshot(self) -> ViewSnapshot:
        # Deep-copy each Pass so the renderer never races with the event-loop
        # writer. TransferView / CompletedTransferView / LogLine / DecoderLogLine
        # are append-once, not mutated in place — a reference copy is enough.
        with self.lock:
            return ViewSnapshot(
                passes=[p.model_copy(deep=True) for p in self.passes],
                recording=self.recording_pass_id,
                decoding=self.decoding.model_copy() if self.decoding else None,
                last_decoding=self.last_decoding.model_copy() if self.last_decoding else None,
                decoding_ended_at=self.decoding_ended_at,
                pending_decoders=len(self.decoders_pending),
                active_transfers=[t.model_copy() for t in self.active_transfers.values()],
                queued_transfers=[t.model_copy() for t in self.queued_transfers.values()],
                completed_transfers=list(self.completed_transfers),
                main_log=list(self.main_log),
                decoder_log=list(self.decoder_log),
                gate=self.gate.model_copy(),
            )

    def _mark_decoding_ended(self) -> None:
        self.decoding = None
        self.decoding_ended_at = datetime.datetime.now()

    def _upsert_pass(self, p: Pass) -> None:
        for i, existing in enumerate(self.passes):
            if existing.id == p.id:
                self.passes[i] = p.model_copy()
                return
        self.passes.append(p.model_copy())
        self.passes.sort(key=lambda x: x.pass_info.start_time)

    def _update_pass_status(
        self, pass_id: str, status: PassStatus, reason: str | None
    ) -> None:
        for p in self.passes:
            if p.id == pass_id:
                p.set_status(status, reason)
                return
