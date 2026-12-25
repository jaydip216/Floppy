"""Zero-dependency Prometheus service metrics and multi-process aggregation.

Exports standard RED (Rate, Errors, Duration), database query, Celery task,
and process health metrics in Prometheus text exposition format (0.0.4) at
``/metrics``.

Multi-process Gunicorn and Celery workers write throttled, atomic per-PID JSON
snapshots into ``METRICS_MULTIPROC_DIR`` and fold dead workers' cumulative
counters/histograms into a per-role rollover file so recycling a worker does
not cause counter drops in Grafana.
"""

from __future__ import annotations

import atexit
import contextlib
import hmac
import json
import logging
import os
import re
import secrets
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from django.conf import settings
from django.db import connection
from django.http import HttpResponse
from django.views.decorators.http import require_safe

from config.runtime_profile import current_anon_rss_bytes

try:
    import fcntl
except ImportError:  # pragma: no cover - not a POSIX host
    fcntl = None

logger = logging.getLogger(__name__)

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

HTTP_DURATION_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)
DB_QUERY_DURATION_BUCKETS: tuple[float, ...] = (
    0.001,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)
CELERY_TASK_DURATION_BUCKETS: tuple[float, ...] = (
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    30.0,
    60.0,
    300.0,
    600.0,
)

_KNOWN_HTTP_METHODS = frozenset(
    {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE"},
)
_KNOWN_DB_OPERATIONS = frozenset({"select", "insert", "update", "delete"})
_EXCLUDED_HTTP_PATHS = frozenset({"/metrics", "/metrics/"})
_ROLE_PATTERN = re.compile(r"^[a-z0-9_-]{1,32}$")
_SNAPSHOT_PATTERN = re.compile(r"^worker-([a-z0-9_-]+)-(\d+)-([0-9a-f]+)\.json$")
_PROC_SELF_STATM = Path("/proc/self/statm")
_MAX_TRACKED_TASKS = 512
_HTTP_NOT_FOUND = 404
_HTTP_INTERNAL_ERROR = 500
_STATM_RSS_FIELD = 1

_METRIC_DEFS: tuple[tuple[str, str, str], ...] = (
    (
        "floppy_http_requests_total",
        "counter",
        "Total HTTP requests served by Floppy.",
    ),
    (
        "floppy_http_request_duration_seconds",
        "histogram",
        "HTTP request latency in seconds.",
    ),
    (
        "floppy_http_requests_in_progress",
        "gauge",
        "HTTP requests currently being processed across live web workers.",
    ),
    (
        "floppy_http_exceptions_total",
        "counter",
        "Unhandled exceptions raised while handling HTTP requests.",
    ),
    (
        "floppy_db_queries_total",
        "counter",
        "Database queries executed during HTTP requests, by SQL operation.",
    ),
    (
        "floppy_db_query_duration_seconds",
        "histogram",
        "Database query execution latency in seconds during HTTP requests.",
    ),
    (
        "floppy_celery_tasks_total",
        "counter",
        "Total Celery tasks processed, by task name and terminal state.",
    ),
    (
        "floppy_celery_task_duration_seconds",
        "histogram",
        "Celery task runtime in seconds.",
    ),
    (
        "floppy_celery_tasks_in_progress",
        "gauge",
        "Celery tasks currently executing across live worker processes.",
    ),
    (
        "floppy_process_cpu_seconds_total",
        "counter",
        "Total CPU time consumed by Floppy processes, by role.",
    ),
    (
        "floppy_process_resident_memory_bytes",
        "gauge",
        "Resident memory (RSS) summed across live Floppy processes, by role.",
    ),
    (
        "floppy_process_anon_memory_bytes",
        "gauge",
        "Anonymous resident memory summed across live Floppy processes, by role.",
    ),
    (
        "floppy_process_start_time_seconds",
        "gauge",
        "Earliest start time (Unix seconds) of live Floppy processes, by role.",
    ),
    (
        "floppy_metrics_workers_reporting",
        "gauge",
        "Number of live worker processes contributing metrics, by role.",
    ),
    (
        "floppy_build_info",
        "gauge",
        "Constant gauge (1) exposing Floppy version and commit metadata.",
    ),
)

_COUNTER_SPECS: dict[str, tuple[str, ...]] = {
    "floppy_http_requests_total": ("method", "route", "status"),
    "floppy_http_exceptions_total": ("method", "route", "exception_type"),
    "floppy_db_queries_total": ("operation",),
    "floppy_celery_tasks_total": ("task", "state"),
}

_HISTOGRAM_SPECS: dict[str, tuple[tuple[str, ...], tuple[float, ...]]] = {
    "floppy_http_request_duration_seconds": (
        ("method", "route"),
        HTTP_DURATION_BUCKETS,
    ),
    "floppy_db_query_duration_seconds": ((), DB_QUERY_DURATION_BUCKETS),
    "floppy_celery_task_duration_seconds": (("task",), CELERY_TASK_DURATION_BUCKETS),
}


def metrics_enabled() -> bool:
    """Return whether Prometheus metrics collection and /metrics are enabled."""
    return bool(getattr(settings, "METRICS_ENABLED", False))


def process_role() -> str:
    """Return a normalized, low-cardinality role label for this process."""
    raw = str(os.environ.get("FLOPPY_PROCESS_ROLE") or "web").strip().lower()
    return raw if _ROLE_PATTERN.fullmatch(raw) else "web"


def _multiproc_dir() -> Path | None:
    raw = str(getattr(settings, "METRICS_MULTIPROC_DIR", "") or "").strip()
    return Path(raw) if raw else None


def _flush_interval_seconds() -> float:
    return float(getattr(settings, "METRICS_FLUSH_INTERVAL_SECONDS", 2.0))


def _current_rss_bytes() -> int | None:
    """Return this process's resident memory (RSS) in bytes when /proc exists."""
    try:
        fields = _PROC_SELF_STATM.read_text(encoding="ascii").split()
        pages = int(fields[_STATM_RSS_FIELD])
        return pages * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        return None


def _is_pid_alive(pid: int) -> bool:
    """Return True when ``pid`` exists (even if owned by another user)."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _label_key(labels: tuple[str, ...]) -> str:
    return json.dumps(labels, separators=(",", ":"))


def _parse_label_key(raw: str) -> tuple[str, ...]:
    parsed = json.loads(raw)
    if isinstance(parsed, list):
        return tuple(str(item) for item in parsed)
    return ()


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_number(value: float) -> str:
    if value == int(value):
        return str(int(value))
    return f"{value:.6f}".rstrip("0").rstrip(".")


def _format_labels(names: tuple[str, ...], values: tuple[str, ...]) -> str:
    if not names:
        return ""
    pairs = ",".join(
        f'{name}="{_escape_label(value)}"'
        for name, value in zip(names, values, strict=True)
    )
    return f"{{{pairs}}}"


def _empty_counters() -> dict[str, dict[str, int]]:
    return {name: {} for name in _COUNTER_SPECS}


def _empty_histograms() -> dict[str, dict[str, dict[str, Any]]]:
    return {name: {} for name in _HISTOGRAM_SPECS}


class _ProcessState:
    """Fork-safe, thread-safe in-memory metrics for the current OS process."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self._init_for_current_pid()

    def _init_for_current_pid(self) -> None:
        self.pid = os.getpid()
        self.role = process_role()
        self.boot_nonce = secrets.token_hex(6)
        self.start_time = time.time()
        self.last_flush_mono = 0.0
        self.counters = _empty_counters()
        self.histograms = _empty_histograms()
        self.http_in_progress = 0
        self.celery_in_progress = 0
        self.task_starts: dict[str, float] = {}
        self.retired = False

    def ensure_pid(self) -> None:
        if os.getpid() != self.pid:
            # Gunicorn preload_app and Celery prefork share module globals;
            # drop parent state immediately inside a newly forked child.
            self.lock = threading.Lock()
            self._init_for_current_pid()

    def reset(self) -> None:
        self.lock = threading.Lock()
        self._init_for_current_pid()

    def inc_counter(self, name: str, labels: tuple[str, ...], amount: int = 1) -> None:
        self.ensure_pid()
        key = _label_key(labels)
        with self.lock:
            bucket = self.counters[name]
            bucket[key] = bucket.get(key, 0) + amount

    def observe_histogram(
        self,
        name: str,
        labels: tuple[str, ...],
        value: float,
    ) -> None:
        self.ensure_pid()
        key = _label_key(labels)
        _, bounds = _HISTOGRAM_SPECS[name]
        safe_value = max(0.0, float(value))
        with self.lock:
            series = self.histograms[name].get(key)
            if series is None:
                series = {
                    "buckets": [0] * len(bounds),
                    "sum": 0.0,
                    "count": 0,
                }
                self.histograms[name][key] = series
            buckets = series["buckets"]
            for idx, bound in enumerate(bounds):
                if safe_value <= bound:
                    buckets[idx] += 1
            series["sum"] += safe_value
            series["count"] += 1

    def snapshot_locked(self) -> dict[str, Any]:
        rss = _current_rss_bytes()
        anon = current_anon_rss_bytes()
        return {
            "pid": self.pid,
            "role": self.role,
            "boot_nonce": self.boot_nonce,
            "start_time": self.start_time,
            "cpu_seconds": time.process_time(),
            "rss_bytes": rss if rss is not None else 0,
            "anon_bytes": anon if anon is not None else 0,
            "http_in_progress": self.http_in_progress,
            "celery_in_progress": self.celery_in_progress,
            "counters": {name: dict(values) for name, values in self.counters.items()},
            "histograms": {
                name: {
                    key: {
                        "buckets": list(series["buckets"]),
                        "sum": series["sum"],
                        "count": series["count"],
                    }
                    for key, series in values.items()
                }
                for name, values in self.histograms.items()
            },
        }


_state = _ProcessState()


def reset_for_fork() -> None:
    """Reset process-local metrics state after forking a worker process."""
    _state.reset()


def reset_all_metrics() -> None:
    """Reset local metrics state (intended for tests)."""
    _state.reset()


def _atomic_write_json(target: Path, payload: dict[str, Any]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".metrics-",
        suffix=".tmp",
        dir=str(target.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"))
        Path(tmp_name).replace(target)
    except Exception:
        with contextlib.suppress(OSError):
            Path(tmp_name).unlink()
        raise


def _snapshot_path(directory: Path) -> Path:
    return directory / f"worker-{_state.role}-{_state.pid}-{_state.boot_nonce}.json"


def flush_snapshot(*, force: bool = False) -> None:
    """Write this process's metrics snapshot if multiproc mode is configured."""
    if not metrics_enabled():
        return
    directory = _multiproc_dir()
    if directory is None:
        return
    _state.ensure_pid()
    now_mono = time.monotonic()
    with _state.lock:
        if _state.retired:
            return
        if not force and now_mono - _state.last_flush_mono < _flush_interval_seconds():
            return
        payload = _state.snapshot_locked()
        _state.last_flush_mono = now_mono
    try:
        _atomic_write_json(_snapshot_path(directory), payload)
    except Exception:
        logger.debug("Prometheus metrics snapshot write failed", exc_info=True)


def _merge_counters_into(
    target: dict[str, dict[str, int]],
    source: dict[str, dict[str, Any]],
) -> None:
    for name in _COUNTER_SPECS:
        src_series = source.get(name)
        if not isinstance(src_series, dict):
            continue
        dst_series = target[name]
        for key, value in src_series.items():
            dst_series[key] = dst_series.get(key, 0) + int(value)


def _merge_histograms_into(
    target: dict[str, dict[str, dict[str, Any]]],
    source: dict[str, dict[str, Any]],
) -> None:
    for name, (_, bounds) in _HISTOGRAM_SPECS.items():
        src_series = source.get(name)
        if not isinstance(src_series, dict):
            continue
        dst_series = target[name]
        bucket_count = len(bounds)
        for key, value in src_series.items():
            if not isinstance(value, dict):
                continue
            src_buckets = value.get("buckets") or []
            if len(src_buckets) != bucket_count:
                continue
            existing = dst_series.get(key)
            if existing is None:
                existing = {
                    "buckets": [0] * bucket_count,
                    "sum": 0.0,
                    "count": 0,
                }
                dst_series[key] = existing
            dst_buckets = existing["buckets"]
            for idx, count in enumerate(src_buckets):
                dst_buckets[idx] += int(count)
            existing["sum"] += float(value.get("sum", 0.0))
            existing["count"] += int(value.get("count", 0))


def _empty_retired() -> dict[str, Any]:
    return {
        "cpu_seconds": {},
        "counters": _empty_counters(),
        "histograms": _empty_histograms(),
    }


def _fold_snapshot_into_retired(retired: dict[str, Any], snap: dict[str, Any]) -> None:
    role = str(snap.get("role") or "web")
    cpu_map = retired.setdefault("cpu_seconds", {})
    cpu_map[role] = float(cpu_map.get(role, 0.0)) + float(snap.get("cpu_seconds", 0.0))
    _merge_counters_into(retired["counters"], snap.get("counters") or {})
    _merge_histograms_into(retired["histograms"], snap.get("histograms") or {})


def _lock_rollover(directory: Path):
    directory.mkdir(parents=True, exist_ok=True)
    lock_path = directory / ".rollover.lock"
    handle = lock_path.open("a+", encoding="utf-8")
    if fcntl is not None:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
    return handle


def _unlock_rollover(handle) -> None:
    try:
        if fcntl is not None:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def _read_json_file(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError, ValueError):
        return None


def flush_and_retire() -> None:
    """Fold this process's final counters into the shared rollover file on exit."""
    if not metrics_enabled():
        return
    directory = _multiproc_dir()
    if directory is None:
        return
    _state.ensure_pid()
    with _state.lock:
        if _state.retired:
            return
        _state.retired = True
        payload = _state.snapshot_locked()
    snap_path = _snapshot_path(directory)
    retired_path = directory / "retired.json"
    try:
        lock_handle = _lock_rollover(directory)
        try:
            retired = _read_json_file(retired_path) or _empty_retired()
            retired.setdefault("cpu_seconds", {})
            retired.setdefault("counters", _empty_counters())
            retired.setdefault("histograms", _empty_histograms())
            for name in _COUNTER_SPECS:
                retired["counters"].setdefault(name, {})
            for name in _HISTOGRAM_SPECS:
                retired["histograms"].setdefault(name, {})
            _fold_snapshot_into_retired(retired, payload)
            _atomic_write_json(retired_path, retired)
            with contextlib.suppress(OSError):
                snap_path.unlink(missing_ok=True)
        finally:
            _unlock_rollover(lock_handle)
    except Exception:
        logger.debug("Prometheus metrics retirement failed", exc_info=True)


atexit.register(flush_and_retire)


def _normalize_method(method: str) -> str:
    upper = (method or "OTHER").upper()
    return upper if upper in _KNOWN_HTTP_METHODS else "OTHER"


def _normalize_route(request: Any, status_code: int) -> str:
    resolver_match = getattr(request, "resolver_match", None)
    if resolver_match is not None:
        route = getattr(resolver_match, "route", "") or ""
        if route:
            return route if route.startswith("/") else f"/{route}"
        view_name = getattr(resolver_match, "view_name", "") or ""
        if view_name:
            return view_name
        return "/"
    if status_code == _HTTP_NOT_FOUND:
        return "unmatched"
    return "unknown"


def _sql_operation(sql: str) -> str:
    stripped = sql.lstrip()
    if not stripped:
        return "other"
    first = stripped.split(None, 1)[0].lower()
    return first if first in _KNOWN_DB_OPERATIONS else "other"


def record_http_request(
    method: str,
    route: str,
    status_code: int,
    duration_seconds: float,
    *,
    exception_type: str | None = None,
) -> None:
    """Record one completed HTTP request's RED metrics."""
    norm_method = _normalize_method(method)
    _state.inc_counter(
        "floppy_http_requests_total",
        (norm_method, route, str(status_code)),
    )
    _state.observe_histogram(
        "floppy_http_request_duration_seconds",
        (norm_method, route),
        duration_seconds,
    )
    if exception_type:
        _state.inc_counter(
            "floppy_http_exceptions_total",
            (norm_method, route, exception_type),
        )
    flush_snapshot()


def record_db_query(sql: str, duration_seconds: float) -> None:
    """Record one database query operation count and latency."""
    _state.inc_counter("floppy_db_queries_total", (_sql_operation(sql),))
    _state.observe_histogram(
        "floppy_db_query_duration_seconds",
        (),
        duration_seconds,
    )


def record_celery_task_start(task_id: str | None, task_name: str | None) -> None:
    """Mark a Celery task as started."""
    if not metrics_enabled():
        return
    _state.ensure_pid()
    name = task_name or "unknown"
    _state.inc_counter("floppy_celery_tasks_total", (name, "started"))
    with _state.lock:
        _state.celery_in_progress += 1
        if task_id:
            if len(_state.task_starts) >= _MAX_TRACKED_TASKS:
                oldest = min(_state.task_starts, key=_state.task_starts.__getitem__)
                _state.task_starts.pop(oldest, None)
            _state.task_starts[task_id] = time.perf_counter()
    flush_snapshot()


def _celery_terminal_state(state: str | None) -> str:
    upper = (state or "").upper()
    mapping = {
        "SUCCESS": "succeeded",
        "FAILURE": "failed",
        "RETRY": "retried",
        "REVOKED": "revoked",
        "IGNORED": "ignored",
    }
    return mapping.get(upper, "other")


def record_celery_task_finish(
    task_id: str | None,
    task_name: str | None,
    state: str | None,
) -> None:
    """Mark a Celery task as finished and record its runtime and state."""
    if not metrics_enabled():
        return
    _state.ensure_pid()
    name = task_name or "unknown"
    started = None
    with _state.lock:
        _state.celery_in_progress = max(0, _state.celery_in_progress - 1)
        if task_id:
            started = _state.task_starts.pop(task_id, None)
    _state.inc_counter(
        "floppy_celery_tasks_total",
        (name, _celery_terminal_state(state)),
    )
    if started is not None:
        _state.observe_histogram(
            "floppy_celery_task_duration_seconds",
            (name,),
            time.perf_counter() - started,
        )
    flush_snapshot()


def _collect_aggregate() -> dict[str, Any]:
    """Combine live worker snapshots and retired rollover totals."""
    flush_snapshot(force=True)
    directory = _multiproc_dir()
    counters = _empty_counters()
    histograms = _empty_histograms()
    cpu_by_role: dict[str, float] = {}
    rss_by_role: dict[str, int] = {}
    anon_by_role: dict[str, int] = {}
    start_by_role: dict[str, float] = {}
    workers_by_role: dict[str, int] = {}
    http_in_progress = 0
    celery_in_progress = 0

    snapshots: list[dict[str, Any]] = []
    if directory is None:
        _state.ensure_pid()
        with _state.lock:
            snapshots.append(_state.snapshot_locked())
    else:
        retired_path = directory / "retired.json"
        lock_handle = _lock_rollover(directory)
        try:
            retired = _read_json_file(retired_path) or _empty_retired()
            retired.setdefault("cpu_seconds", {})
            retired.setdefault("counters", _empty_counters())
            retired.setdefault("histograms", _empty_histograms())
            for name in _COUNTER_SPECS:
                retired["counters"].setdefault(name, {})
            for name in _HISTOGRAM_SPECS:
                retired["histograms"].setdefault(name, {})

            retired_dirty = False
            for entry in sorted(directory.iterdir()):
                match = _SNAPSHOT_PATTERN.fullmatch(entry.name)
                if match is None:
                    continue
                pid = int(match.group(2))
                snap = _read_json_file(entry)
                if snap is None:
                    continue
                if pid == os.getpid() or _is_pid_alive(pid):
                    snapshots.append(snap)
                else:
                    _fold_snapshot_into_retired(retired, snap)
                    retired_dirty = True
                    with contextlib.suppress(OSError):
                        entry.unlink(missing_ok=True)

            if retired_dirty:
                _atomic_write_json(retired_path, retired)

            for role, value in (retired.get("cpu_seconds") or {}).items():
                cpu_by_role[role] = cpu_by_role.get(role, 0.0) + float(value)
            _merge_counters_into(counters, retired.get("counters") or {})
            _merge_histograms_into(histograms, retired.get("histograms") or {})
        finally:
            _unlock_rollover(lock_handle)

        # Ensure the serving process is always represented even if snapshot
        # directory writes were momentarily unavailable.
        if not any(snap.get("pid") == os.getpid() for snap in snapshots):
            _state.ensure_pid()
            with _state.lock:
                snapshots.append(_state.snapshot_locked())

    for snap in snapshots:
        role = str(snap.get("role") or "web")
        cpu_by_role[role] = cpu_by_role.get(role, 0.0) + float(
            snap.get("cpu_seconds", 0.0),
        )
        rss_by_role[role] = rss_by_role.get(role, 0) + int(snap.get("rss_bytes", 0))
        anon_by_role[role] = anon_by_role.get(role, 0) + int(snap.get("anon_bytes", 0))
        workers_by_role[role] = workers_by_role.get(role, 0) + 1
        started = float(snap.get("start_time", 0.0))
        if started > 0:
            existing = start_by_role.get(role)
            start_by_role[role] = (
                started if existing is None else min(existing, started)
            )
        http_in_progress += int(snap.get("http_in_progress", 0))
        celery_in_progress += int(snap.get("celery_in_progress", 0))
        _merge_counters_into(counters, snap.get("counters") or {})
        _merge_histograms_into(histograms, snap.get("histograms") or {})

    return {
        "counters": counters,
        "histograms": histograms,
        "cpu_by_role": cpu_by_role,
        "rss_by_role": rss_by_role,
        "anon_by_role": anon_by_role,
        "start_by_role": start_by_role,
        "workers_by_role": workers_by_role,
        "http_in_progress": http_in_progress,
        "celery_in_progress": celery_in_progress,
    }


def render_prometheus_metrics() -> str:
    """Render all registered Floppy metrics in Prometheus 0.0.4 text format."""
    data = _collect_aggregate()
    lines: list[str] = []

    version = str(getattr(settings, "VERSION", "") or "unknown")
    commit = str(getattr(settings, "COMMIT_SHA_SHORT", "") or "unknown")

    for name, metric_type, help_text in _METRIC_DEFS:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} {metric_type}")

        if name in _COUNTER_SPECS:
            label_names = _COUNTER_SPECS[name]
            for key, value in sorted(data["counters"][name].items()):
                labels = _format_labels(label_names, _parse_label_key(key))
                lines.append(f"{name}{labels} {value}")
        elif name in _HISTOGRAM_SPECS:
            label_names, bounds = _HISTOGRAM_SPECS[name]
            for key, series in sorted(data["histograms"][name].items()):
                label_values = _parse_label_key(key)
                for bound, count in zip(bounds, series["buckets"], strict=True):
                    b_labels = _format_labels(
                        (*label_names, "le"),
                        (*label_values, _format_number(bound)),
                    )
                    lines.append(f"{name}_bucket{b_labels} {count}")
                inf_labels = _format_labels(
                    (*label_names, "le"),
                    (*label_values, "+Inf"),
                )
                lines.append(f"{name}_bucket{inf_labels} {series['count']}")
                base_labels = _format_labels(label_names, label_values)
                lines.append(
                    f"{name}_sum{base_labels} {_format_number(series['sum'])}",
                )
                lines.append(f"{name}_count{base_labels} {series['count']}")
        elif name == "floppy_http_requests_in_progress":
            lines.append(f"{name} {data['http_in_progress']}")
        elif name == "floppy_celery_tasks_in_progress":
            lines.append(f"{name} {data['celery_in_progress']}")
        elif name == "floppy_process_cpu_seconds_total":
            for role, value in sorted(data["cpu_by_role"].items()):
                lines.append(
                    f'{name}{{role="{_escape_label(role)}"}} {_format_number(value)}',
                )
        elif name == "floppy_process_resident_memory_bytes":
            for role, value in sorted(data["rss_by_role"].items()):
                lines.append(f'{name}{{role="{_escape_label(role)}"}} {value}')
        elif name == "floppy_process_anon_memory_bytes":
            for role, value in sorted(data["anon_by_role"].items()):
                lines.append(f'{name}{{role="{_escape_label(role)}"}} {value}')
        elif name == "floppy_process_start_time_seconds":
            for role, value in sorted(data["start_by_role"].items()):
                lines.append(
                    f'{name}{{role="{_escape_label(role)}"}} {_format_number(value)}',
                )
        elif name == "floppy_metrics_workers_reporting":
            for role, value in sorted(data["workers_by_role"].items()):
                lines.append(f'{name}{{role="{_escape_label(role)}"}} {value}')
        elif name == "floppy_build_info":
            labels = _format_labels(("version", "commit"), (version, commit))
            lines.append(f"{name}{labels} 1")

    return "\n".join(lines) + "\n"


def _is_authorized(request) -> bool:
    expected = str(getattr(settings, "METRICS_TOKEN", "") or "")
    if not expected:
        return True
    header = request.META.get("HTTP_AUTHORIZATION", "")
    prefix = "Bearer "
    if not header.startswith(prefix):
        return False
    supplied = header[len(prefix) :]
    return hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))


@require_safe
def metrics_view(request):
    """Serve Prometheus metrics when enabled and authorized."""
    if not metrics_enabled():
        return HttpResponse(status=404)
    if not _is_authorized(request):
        response = HttpResponse("Unauthorized\n", status=401, content_type="text/plain")
        response["WWW-Authenticate"] = "Bearer"
        response["Cache-Control"] = "no-store"
        return response
    body = render_prometheus_metrics()
    response = HttpResponse(body, content_type=PROMETHEUS_CONTENT_TYPE)
    response["Cache-Control"] = "no-store"
    return response


class PrometheusMetricsMiddleware:
    """Record low-cardinality HTTP and DB metrics for Prometheus scraping."""

    def __init__(self, get_response):
        """Store the next middleware/view handler."""
        self.get_response = get_response

    def __call__(self, request):
        """Time the request and its database queries when metrics are enabled."""
        if not metrics_enabled() or request.path_info in _EXCLUDED_HTTP_PATHS:
            return self.get_response(request)

        _state.ensure_pid()

        def observe_query(execute, sql, params, many, context):
            started = time.perf_counter()
            try:
                return execute(sql, params, many, context)
            finally:
                record_db_query(sql, time.perf_counter() - started)

        with _state.lock:
            _state.http_in_progress += 1
        start = time.perf_counter()
        status_code = _HTTP_INTERNAL_ERROR
        exception_type: str | None = None
        try:
            with connection.execute_wrapper(observe_query):
                response = self.get_response(request)
            status_code = response.status_code
        except Exception as exc:
            exception_type = type(exc).__name__
            raise
        else:
            return response
        finally:
            duration = time.perf_counter() - start
            with _state.lock:
                _state.http_in_progress = max(0, _state.http_in_progress - 1)
            route = _normalize_route(request, status_code)
            record_http_request(
                request.method,
                route,
                status_code,
                duration,
                exception_type=exception_type,
            )
