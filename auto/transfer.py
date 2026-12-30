from __future__ import annotations

import asyncio
import collections
import datetime
import errno
import logging
import os
import threading
import time
import uuid
from typing import Callable, Deque, Dict, List, Optional

from . import events as E
from . import golden
from .bus import EventBus
from .decode_gate import DecodeGate
from .models import GroundstationConfig, IQ_DATA_FILE_EXTENSION, Pass, TransferRequest, UploadedFile
from .state import StateStore

logger = logging.getLogger("groundstation.transfer")

MAX_ATTEMPTS = 3

# Disk-full retries are handled separately from MAX_ATTEMPTS: the condition
# clears on its own once another upload completes and frees space, so we wait
# longer and don't burn through the regular attempt budget.
DISK_FULL_BACKOFF_INITIAL = 60
DISK_FULL_BACKOFF_MAX = 600
MAX_DISK_RETRIES = 60

# Seconds to wait before re-checking when the NAS is not mounted.
NAS_UNMOUNTED_WAIT = 60


def uploaded_file_for(
    p: Pass,
    source: str,
    dest: str,
    label: Optional[str] = None,
    size: Optional[int] = None,
    ts: "Optional[datetime.datetime]" = None,
) -> UploadedFile:
    """Describe an upload of `source` (a file in the pass dir) to `dest`.

    The path is the file's place in the pass directory, with `.zst` added
    when it was compressed on the way.
    """
    rel = os.path.relpath(source, p.pass_dir)
    if rel.startswith(".."):
        rel = os.path.basename(dest)
    if dest.endswith(".zst") and not rel.endswith(".zst"):
        rel += ".zst"
    return UploadedFile(path=rel, label=label, size=size, ts=ts)


def _is_disk_full(error: BaseException) -> bool:
    if isinstance(error, OSError) and error.errno == errno.ENOSPC:
        return True
    msg = str(error).lower()
    return "no space left on device" in msg or "enospc" in msg


class _RateMeter:
    """Exponentially smoothed throughput (bytes/s) from (time, bytes) samples."""

    def __init__(self, alpha: float = 0.3) -> None:
        self._alpha = alpha
        self._t: Optional[float] = None
        self._b = 0
        self.rate = 0.0
        self.last_bytes = 0

    def update(self, now: float, copied: int) -> float:
        self.last_bytes = copied
        if self._t is not None and now > self._t and copied >= self._b:
            inst = (copied - self._b) / (now - self._t)
            self.rate = inst if self.rate == 0.0 else self._alpha * inst + (1 - self._alpha) * self.rate
        self._t, self._b = now, copied
        return self.rate


class TransferService:
    """Event-driven transfer worker pool.

    Subscribes to TransferQueued, emits TransferStarted/Progress/Completed/Failed.
    Persists the queue as a JSONL log (via StateStore). Interrupted uploads
    are redone from the start — see :func:`_copy_with_progress_sync`.
    """

    def __init__(
        self,
        cfg: GroundstationConfig,
        bus: EventBus,
        state: StateStore,
        gate: Optional[DecodeGate] = None,
        num_workers: int = 4,
        passes: Optional[Dict[str, Pass]] = None,
    ) -> None:
        self._cfg = cfg
        # Shared pass table: each finished upload is recorded on its pass so
        # the UI can show which files of a pass reached the NAS.
        self._passes = passes
        self._bus = bus
        self._state = state
        self._gate = gate
        self._num_workers = num_workers
        self._queue: asyncio.Queue[TransferRequest] = asyncio.Queue()
        self._stop = asyncio.Event()
        # Mirror of _stop that an executor-thread copy worker can poll. Plain
        # threading.Event because the asyncio.Event isn't safe to read from
        # another thread without scheduling back onto the loop.
        self._stop_thread = threading.Event()
        self._workers: List[asyncio.Task] = []
        self._sub_task: Optional[asyncio.Task] = None

        self._active: Dict[str, E.TransferProgress] = {}
        # Requests a worker is processing (incl. retry back-off sleeps).
        self._inflight: Dict[str, TransferRequest] = {}
        self._completed_tail: Deque[E.TransferCompleted] = collections.deque(maxlen=50)
        self._active_lock = asyncio.Lock()

    @property
    def active(self) -> Dict[str, E.TransferProgress]:
        return self._active

    async def run(self) -> None:
        sub = self._bus.subscribe(E.TransferQueued, name="transfer.ingest", queue_size=256)

        async def ingest() -> None:
            async for event in sub:
                if isinstance(event, E.TransferQueued):
                    await self._queue.put(event.request)

        self._sub_task = asyncio.create_task(ingest())

        reloaded = 0
        for req in self._state.load_transfer_queue():
            await self._bus.publish(E.TransferQueued(request=req))
            reloaded += 1
        if reloaded:
            logger.info("transfer: queued %d recovered item(s)", reloaded)
        self._workers = [
            asyncio.create_task(self._worker(i)) for i in range(self._num_workers)
        ]
        try:
            await self._stop.wait()
        finally:
            for w in self._workers:
                w.cancel()
            if self._sub_task:
                self._sub_task.cancel()
            for t in [*self._workers, self._sub_task]:
                if t is None:
                    continue
                try:
                    await t
                except asyncio.CancelledError:
                    pass
            sub.close()

    def stop(self) -> None:
        self._stop.set()
        self._stop_thread.set()

    async def _worker(self, worker_id: int) -> None:
        loop = asyncio.get_running_loop()
        while not self._stop.is_set():
            try:
                req = await self._queue.get()
            except asyncio.CancelledError:
                raise
            self._inflight[req.id] = req
            try:
                await self._process(req, loop)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("worker %d: unhandled error", worker_id)
            finally:
                self._inflight.pop(req.id, None)

    async def _record_on_pass(
        self,
        req: TransferRequest,
        source: str,
        dest: str,
        size: Optional[int],
        ts: "datetime.datetime",
    ) -> None:
        p = self._passes.get(req.pass_id) if (self._passes is not None and req.pass_id) else None
        if p is None:
            return
        entry = uploaded_file_for(p, source, dest, label=req.label, size=size, ts=ts)
        p.uploads = [u for u in p.uploads if u.path != entry.path] + [entry]
        await self._state.save_pass_async(p)
        await self._bus.publish(
            E.PassUploadsChanged(pass_id=p.id, uploads=[u.model_copy() for u in p.uploads])
        )

    def _pass_pending(self, pass_id: str, except_id: str) -> bool:
        """Whether other uploads of the pass are still queued or running."""
        queued = list(self._queue._queue)  # type: ignore[attr-defined]
        return any(
            r.pass_id == pass_id and r.id != except_id
            for r in (*queued, *self._inflight.values())
        )

    async def _copy_golden(self, req: TransferRequest) -> None:
        """Once the last upload of a golden pass is done, copy its whole NAS
        folder into the golden folder (unchanged files are skipped, so this
        also picks up files that arrive later)."""
        p = self._passes.get(req.pass_id) if (self._passes is not None and req.pass_id) else None
        if p is None or p.golden is None or self._cfg is None:
            return
        if self._pass_pending(p.id, req.id):
            return
        try:
            n = await asyncio.get_running_loop().run_in_executor(
                None, golden.copy_pass_folder, self._cfg.nas_directory, p
            )
            logger.info("golden: copied %d file(s) of %s into its golden folder", n, p.id)
        except Exception:
            logger.exception("golden: copying the pass folder of %s failed", p.id)

    async def _process(self, req: TransferRequest, loop: asyncio.AbstractEventLoop) -> None:
        original_source = req.source_path
        if not os.path.exists(original_source):
            logger.warning("source missing, dropping transfer: %s", original_source)
            await self._state.transfer_tombstone_async(req.id)
            await self._bus.publish(
                E.TransferFailed(
                    request_id=req.id,
                    source_path=original_source,
                    error="source file missing",
                    will_retry=False,
                )
            )
            return

        if getattr(self._cfg, "nas_require_mount", False) and not os.path.ismount(self._cfg.nas_directory):
            # Share is not mounted: writing now would land on the local disk
            # underneath the mount point. Wait and requeue; no attempt is used.
            logger.warning(
                "%s is not mounted, holding upload of %s", self._cfg.nas_directory, original_source
            )
            await asyncio.sleep(NAS_UNMOUNTED_WAIT)
            await self._bus.publish(E.TransferQueued(request=req))
            return

        await self._bus.publish(
            E.TransferStarted(
                request_id=req.id,
                source_path=original_source,
                destination_path=req.destination_path,
                label=req.label,
            )
        )

        working_source = original_source
        working_dest = req.destination_path

        if req.compress and working_source.endswith(IQ_DATA_FILE_EXTENSION) and not req.keep_source:
            try:
                if self._gate is not None:
                    async with self._gate.cpu_slot() as kill_event:
                        if self._stop.is_set():
                            return
                        working_source = await compress_file(working_source, stop_event=kill_event)
                else:
                    working_source = await compress_file(working_source)
                if not working_dest.endswith(".zst"):
                    working_dest = working_dest + ".zst"
            except CompressionInterrupted:
                logger.info(
                    "compression of %s interrupted by recorder — re-queueing",
                    original_source,
                )
                await self._bus.publish(E.TransferQueued(request=req))
                return
            except Exception as e:
                if _is_disk_full(e):
                    # Disk full: re-queue with long backoff. Falling through to
                    # raw upload would consume far more bandwidth and NAS space
                    # than waiting for an in-flight upload to free local space.
                    await self._handle_failure(
                        req, original_source, original_source, req.destination_path, e
                    )
                    return
                logger.error("compression failed for %s: %s — uploading raw", original_source, e)

        async def report(copied: int, total: int, rate_bps: float = 0.0) -> None:
            progress = E.TransferProgress(
                request_id=req.id,
                source_path=original_source,
                copied=copied,
                total=total,
                rate_bps=rate_bps,
            )
            async with self._active_lock:
                self._active[req.id] = progress
            await self._bus.publish(progress)

        # Throttle progress updates to ~4 Hz plus terminal points. Without
        # this, a 1 GB file at 50 MB/s would fire 30k+ bus events.
        last_emit = [0.0]
        last_copied = [0]
        rate = _RateMeter()
        copy_started = time.monotonic()

        def throttled(copied: int, total: int) -> None:
            now = time.monotonic()
            is_last = total > 0 and copied >= total
            if not is_last and now - last_emit[0] < 0.25 and copied - last_copied[0] < (1 << 20):
                return
            last_emit[0] = now
            last_copied[0] = copied
            rate_bps = rate.update(now, copied)
            # Loop may already be closed if we're shutting down while the
            # executor thread is still running. run_coroutine_threadsafe
            # would create the coroutine and then raise before scheduling
            # it, leaving it dangling — Python emits "coroutine was never
            # awaited". Skip cleanly and close the coroutine ourselves.
            if loop.is_closed():
                return
            coro = report(copied, total, rate_bps)
            try:
                asyncio.run_coroutine_threadsafe(coro, loop)
            except RuntimeError:
                coro.close()

        try:
            await loop.run_in_executor(
                None,
                _copy_with_progress_sync,
                working_source,
                working_dest,
                throttled,
                self._stop_thread,
            )
        except TransferAborted:
            # Shutting down. Leave the queue entry intact (no tombstone, no
            # retry-with-backoff) so the upload is redone on the next start.
            async with self._active_lock:
                self._active.pop(req.id, None)
            return
        except Exception as e:
            async with self._active_lock:
                self._active.pop(req.id, None)
            await self._handle_failure(req, original_source, working_source, working_dest, e)
            return

        try:
            uploaded_size: Optional[int] = os.path.getsize(working_source)
        except OSError:
            uploaded_size = None

        if not req.keep_source:
            # If we compressed, working_source (.zst) AND original_source (.bin)
            # may both exist on disk. Clean up both.
            for path in {working_source, original_source}:
                try:
                    if os.path.exists(path):
                        os.remove(path)
                except OSError:
                    logger.exception("could not remove %s after upload", path)

        async with self._active_lock:
            self._active.pop(req.id, None)
        await self._state.transfer_tombstone_async(req.id)

        duration = time.monotonic() - copy_started
        size = rate.last_bytes
        event = E.TransferCompleted(
            request_id=req.id,
            source_path=original_source,
            destination_path=working_dest,
            label=req.label,
            size=size,
            duration_s=round(duration, 2),
        )
        if size > 0 and duration > 0:
            logger.info(
                "uploaded %s: %.1f MB in %.0fs (%.2f MB/s)",
                req.label or os.path.basename(original_source),
                size / 1e6,
                duration,
                size / duration / 1e6,
            )
        self._completed_tail.append(event)
        await asyncio.get_running_loop().run_in_executor(
            self._state._executor(),
            self._state.record_completed,
            {
                "id": req.id,
                "source": original_source,
                "dest": working_dest,
                "label": req.label,
                "ts": event.ts.isoformat(),
            },
        )
        await self._bus.publish(event)
        await self._record_on_pass(req, original_source, working_dest, uploaded_size, event.ts)
        await self._copy_golden(req)

        try:
            parent = os.path.dirname(working_source)
            if parent and os.path.isdir(parent) and not os.listdir(parent):
                os.rmdir(parent)
        except OSError:
            pass

    async def _handle_failure(
        self,
        req: TransferRequest,
        original_source: str,
        working_source: str,
        working_dest: str,
        error: Exception,
    ) -> None:
        compressed = working_source != original_source and os.path.exists(working_source)

        if _is_disk_full(error):
            disk_retries = req.disk_retry_count + 1
            if disk_retries <= MAX_DISK_RETRIES:
                wait = min(
                    DISK_FULL_BACKOFF_INITIAL * (2 ** (disk_retries - 1)),
                    DISK_FULL_BACKOFF_MAX,
                )
                logger.warning(
                    "transfer hit disk-full (%s). retry %d/%d in %ds",
                    error,
                    disk_retries,
                    MAX_DISK_RETRIES,
                    wait,
                )
                await self._bus.publish(
                    E.TransferFailed(
                        request_id=req.id,
                        source_path=original_source,
                        error=str(error),
                        will_retry=True,
                    )
                )
                await asyncio.sleep(wait)
                retry = TransferRequest(
                    id=str(uuid.uuid4()),
                    source_path=working_source if compressed else original_source,
                    destination_path=working_dest if compressed else req.destination_path,
                    keep_source=req.keep_source,
                    compress=False if compressed else req.compress,
                    attempt=req.attempt,
                    disk_retry_count=disk_retries,
                    pass_id=req.pass_id,
                    label=req.label,
                )
                await self._state.transfer_put_async(retry)
                await self._state.transfer_tombstone_async(req.id)
                await self._bus.publish(E.TransferQueued(request=retry))
                return
            logger.error(
                "transfer failed permanently after %d disk-full retries: %s",
                MAX_DISK_RETRIES,
                original_source,
            )

        attempt = req.attempt + 1
        if attempt < MAX_ATTEMPTS:
            wait = 10 * attempt
            logger.warning(
                "transfer failed (%s). retry %d/%d in %ds",
                error,
                attempt,
                MAX_ATTEMPTS,
                wait,
            )
            await self._bus.publish(
                E.TransferFailed(
                    request_id=req.id,
                    source_path=original_source,
                    error=str(error),
                    will_retry=True,
                )
            )
            await asyncio.sleep(wait)
            # If we already compressed successfully, retry with the compressed
            # path directly so we don't try to re-compress a file we may have
            # (in earlier versions) already deleted. compress=False because
            # the work is done.
            retry = TransferRequest(
                id=str(uuid.uuid4()),
                source_path=working_source if compressed else original_source,
                destination_path=working_dest if compressed else req.destination_path,
                keep_source=req.keep_source,
                compress=False if compressed else req.compress,
                attempt=attempt,
                disk_retry_count=req.disk_retry_count,
                pass_id=req.pass_id,
                label=req.label,
            )
            # Put retry first, THEN tombstone the original. A crash between
            # these two lines leaves both entries in state — the retry wins
            # on reload, so the work is preserved (vs. the reverse order
            # which could silently drop the work).
            await self._state.transfer_put_async(retry)
            await self._state.transfer_tombstone_async(req.id)
            await self._bus.publish(E.TransferQueued(request=retry))
            return

        logger.error(
            "transfer failed permanently after %d attempts: %s", MAX_ATTEMPTS, original_source
        )
        await self._state.transfer_tombstone_async(req.id)
        if not req.keep_source:
            for path in {working_source, original_source}:
                try:
                    if os.path.exists(path):
                        os.remove(path)
                except OSError:
                    pass
        await self._bus.publish(
            E.TransferFailed(
                request_id=req.id,
                source_path=original_source,
                error=str(error),
                will_retry=False,
            )
        )


class TransferAborted(Exception):
    """Raised by ``_copy_with_progress_sync`` when ``stop_event`` was set
    mid-copy. The partial ``.part`` file is discarded by the next attempt,
    which starts over from the beginning."""


# fsync the destination this often: bounds the dirty data a freeze or power
# cut can silently drop, surfaces write errors early, and keeps a CIFS flush
# (triggered by any subprocess spawn closing the inherited fd) short.
FSYNC_EVERY_BYTES = 8 * 1024 * 1024


def _copy_with_progress_sync(
    src: str,
    dst: str,
    report: Callable[[int, int], None],
    stop_event: Optional[threading.Event] = None,
    buffer_size: int = 64 * 1024,
) -> None:
    """Copy ``src`` to ``dst`` via ``dst + ".part"``, always from the start.

    Interrupted uploads are not resumed: after a freeze or power cut the
    partial file on the NAS can contain holes (writes that never left the
    page cache), and appending to it produced corrupt-but-full-size files.
    The ``.part`` file is fsynced periodically and at the end, its size is
    verified, and only then is it renamed to ``dst`` — so a file at ``dst``
    is always complete, and an existing ``dst`` of the right size means a
    previous attempt already finished.

    When ``stop_event`` is set between buffer writes the copy aborts with
    :class:`TransferAborted` so the executor thread exits promptly during
    service shutdown — without this, a slow-but-progressing upload can keep
    the default executor alive long enough to trigger asyncio's 300s
    shutdown_default_executor warning."""
    total = os.path.getsize(src)
    os.makedirs(os.path.dirname(dst), exist_ok=True)

    if os.path.exists(dst) and os.path.getsize(dst) == total:
        report(total, total)
        return

    part = dst + ".part"
    copied = 0
    since_sync = 0
    with open(src, "rb") as fsrc, open(part, "wb") as fdst:
        while True:
            if stop_event is not None and stop_event.is_set():
                raise TransferAborted(f"stopped at {copied}/{total} bytes")
            buf = fsrc.read(buffer_size)
            if not buf:
                break
            fdst.write(buf)
            copied += len(buf)
            since_sync += len(buf)
            if since_sync >= FSYNC_EVERY_BYTES:
                fdst.flush()
                os.fsync(fdst.fileno())
                since_sync = 0
            report(copied, total)
        fdst.flush()
        os.fsync(fdst.fileno())

    written = os.path.getsize(part)
    if written != total:
        raise OSError(f"upload of {src} incomplete: {written} of {total} bytes on destination")
    os.replace(part, dst)


class CompressionInterrupted(Exception):
    """Raised when compress_file's stop_event was signalled mid-run (e.g.
    the recorder started). The partial output has been cleaned up; the
    caller should re-queue the work."""


async def compress_file(
    source_path: str, stop_event: Optional[asyncio.Event] = None
) -> str:
    """Stream-compresses ``source_path`` to ``.zst`` via the system ``zstd``
    binary.

    Writes to ``.zst.tmp`` and renames atomically on success — a crash
    mid-compression leaves only the partial ``.tmp`` (which boot recovery
    cleans up), never a partial ``.zst`` that would be mistaken for valid
    output and uploaded as-is.
    """
    compressed = source_path + ".zst"
    tmp = compressed + ".tmp"
    try:
        os.remove(tmp)
    except OSError:
        pass
    logger.info("compressing %s", source_path)
    proc = await asyncio.create_subprocess_exec(
        "zstd",
        "--no-progress",
        "-9",
        "-f",
        source_path,
        "-o",
        tmp,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )

    comm_task = asyncio.create_task(proc.communicate())
    waiters: List[asyncio.Future] = [comm_task]
    stop_task: Optional[asyncio.Task] = None
    if stop_event is not None:
        stop_task = asyncio.create_task(stop_event.wait())
        waiters.append(stop_task)

    interrupted = False
    try:
        done, _ = await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
        if stop_task is not None and stop_task in done and comm_task not in done:
            interrupted = True
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await asyncio.gather(comm_task, return_exceptions=True)
    except asyncio.CancelledError:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        await asyncio.gather(comm_task, return_exceptions=True)
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise
    finally:
        if stop_task is not None and not stop_task.done():
            stop_task.cancel()

    if interrupted:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise CompressionInterrupted("zstd killed by stop_event")

    _, err = comm_task.result()
    if proc.returncode != 0:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise RuntimeError(
            f"zstd failed with code {proc.returncode}: {err.decode(errors='replace')}"
        )
    os.replace(tmp, compressed)
    return compressed
