"""Read-only V2 market-data feeder for the ``shadow.v2_lane`` drill chain.

The module is deliberately outside the ``CLK-01`` production path. It fetches
(or reads fixture) Tiingo adjusted-close payloads, derives the two causal V2
signal series, asks ``QuantPlatformKit`` to build the candidate, and can append
the result to an isolated ``V2ShadowLane``. It never starts a clock, never
places an order, and never touches broker, order, sizing, or capital state.

Causality rules
---------------
- Only rows dated on or before ``signal_date`` are used. Trailing rows in a
  payload are ignored; the signal date itself is mandatory.
- ``spy_daily_closes`` runs through ``signal_date``: exactly ``sma_window``
  consecutive XNYS sessions ending on the signal date.
- ``monthly_total_returns`` uses *completed* calendar-month end XNYS sessions
  ``<= signal_date``. A mid-month signal date therefore evaluates the latest
  completed month-end (for example, 2026-06-15 uses 2026-05-29), while a
  signal date that is itself the month-end session includes that month.
- Every expected XNYS session and month-end close must be present, finite, and
  strictly positive, otherwise the feeder fails closed with zero lane writes.

Isolation
---------
``chain_id`` values used by ``CLK-01`` (``prod-*``) and the SH-1 drill chain
(``drill-sh1-v1``) are rejected. The default chain is ``shadow-v2-drill``.
This module never imports ``shadow.cloudrun_job``, ``shadow.scheduler``,
``shadow.sizing``, or ``shadow.ledger``.
"""

from __future__ import annotations

import argparse
import calendar as _calendar
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import inspect
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from typing import Any
import uuid

from quant_platform_kit.risk.v2_policy import (
    GENESIS_PREV_RECORD_SHA256,
    V2PolicySpec,
    V2ShadowCandidate,
    V2ShadowEnvelope,
    build_v2_shadow_candidate,
    load_v2_policy,
    verify_v2_shadow_envelope,
)
from shadow.calendar_consumer import (
    DEFAULT_SPEC_DIR,
    CalendarDigestError,
    load_spec,
    resolve_previous_trading_date,
    resolve_session,
)
from shadow.feeder import select_tiingo_adj_close_row
from shadow.feeder_live import LiveFeederError, TiingoDailyAdapter
from shadow.ots import verify_ots_bytes
from shadow.v2_lane import (
    DEFAULT_CHAIN_ID,
    GENESIS_PREV,
    V2LaneError,
    V2ShadowLane,
    verify_envelope,
    verify_payload,
)

RESULT_SCHEMA = "qsl.v2_feeder_result.v1"
REPLAY_SCHEMA = "qsl.v2_feeder_replay.v1"
ARCHIVE_SCHEMA = "qsl.v2_feeder_archive.v1"
FORBIDDEN_CHAIN_IDS = frozenset({"drill-sh1-v1"})
FORBIDDEN_CHAIN_PREFIX = "prod-"
DEFAULT_LOOKBACK_DAYS = 550
MIN_LOOKBACK_DAYS = 450
MAX_LOOKBACK_DAYS = 1500
_HISTORY_SYMBOL = "SPY"

_SIGNAL_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SYMBOL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")
_CHAIN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_RESERVED_LANE_DIR_NAME = "prod-sh2-v2"
_CALENDAR_RULE_MAP_KEYS = ("holidays", "unscheduled_closures", "early_closes")
_CALENDAR_META_KEYS = frozenset(
    {
        *_CALENDAR_RULE_MAP_KEYS,
        "coverage_start_date",
        "coverage_end_date",
        "calendar_version",
    }
)
_ALLOWED_LANE_ENTRIES = frozenset(
    {
        "records.jsonl",
        "head.json",
        "lock",
        "anchor.json",
        "records.jsonl.ots",
        "archive",
    }
)
_RECOVERABLE_HEAD_TMP = "head.json.tmp"


class V2FeederError(ValueError):
    """Raised when the V2 feeder cannot produce or verify a safe read-only record."""


# ---------------------------------------------------------------------------
# Chain isolation
# ---------------------------------------------------------------------------


def validate_chain_id(chain_id: object) -> str:
    """Return a permitted shadow chain id or raise ``V2FeederError``."""
    if (
        not isinstance(chain_id, str)
        or not _CHAIN_ID_RE.fullmatch(chain_id)
        or ".." in chain_id
    ):
        raise V2FeederError(
            "chain_id must be a 1-64 char ASCII slug of alphanumerics, '.', '_', or '-' without '..'"
        )
    lowered = chain_id.casefold()
    if lowered.startswith(FORBIDDEN_CHAIN_PREFIX):
        raise V2FeederError(f"chain_id is reserved for CLK-01 production: {chain_id!r}")
    if lowered in FORBIDDEN_CHAIN_IDS:
        raise V2FeederError(f"chain_id is reserved for the SH-1 drill chain: {chain_id!r}")
    return chain_id


def _paths_overlap(left: Path, right: Path) -> bool:
    """Return True when two resolved paths coincide, overlap, or match by inode."""
    fold = sys.platform == "darwin"
    left_parts = tuple(part.casefold() if fold else part for part in left.parts)
    right_parts = tuple(part.casefold() if fold else part for part in right.parts)
    if (
        left_parts[: len(right_parts)] == right_parts
        or right_parts[: len(left_parts)] == left_parts
    ):
        return True
    for candidate in (left, *left.parents):
        if candidate.exists() and right.exists():
            try:
                if os.path.samefile(candidate, right):
                    return True
            except OSError as exc:
                raise V2FeederError("protected path overlap check failed") from exc
    for candidate in (right, *right.parents):
        if candidate.exists() and left.exists():
            try:
                if os.path.samefile(candidate, left):
                    return True
            except OSError as exc:
                raise V2FeederError("protected path overlap check failed") from exc
    return False


def _assert_valid_v2_lane_directory(
    root: Path,
    *,
    allow_transient_head_tmp: bool = False,
) -> None:
    """Fail closed unless ``root`` is (or can become) an isolated V2 lane dir.

    A CLK-01 production directory (empty or populated) or any symlinked/foreign
    directory is never treated as a V2 lane. The check runs before any read or
    write so a foreign or production directory is never mutated.
    """
    if root.is_symlink():
        raise V2FeederError(f"lane_dir must not be a symlink: {str(root)!r}")
    try:
        resolved = root.resolve()
    except (OSError, RuntimeError) as exc:
        raise V2FeederError(f"lane_dir is unresolvable: {str(root)!r}") from exc
    for part in (*root.parts, *resolved.parts):
        lowered = part.casefold()
        if lowered == _RESERVED_LANE_DIR_NAME or lowered.startswith(FORBIDDEN_CHAIN_PREFIX):
            raise V2FeederError(
                f"lane_dir is reserved for CLK-01 production: {str(root)!r}"
            )
    prod_default_root = Path("/var/lib/shadow").resolve()
    if _paths_overlap(resolved, prod_default_root):
        raise V2FeederError(
            f"lane_dir is reserved for CLK-01 production path: {str(root)!r}"
        )
    for env_name, take_parent in (
        ("SHADOW_DATA_DIR", False),
        ("SHADOW_TRUSTED_HEAD_ANCHOR_PATH", True),
    ):
        env_raw = os.environ.get(env_name, "").strip()
        if not env_raw:
            continue
        try:
            protected = Path(env_raw).expanduser().resolve()
        except (OSError, RuntimeError) as exc:
            raise V2FeederError(
                f"protected path {env_name} is unresolvable"
            ) from exc
        if take_parent:
            protected = protected.parent
        if _paths_overlap(resolved, protected):
            raise V2FeederError(
                f"lane_dir conflicts with protected {env_name}: {str(root)!r}"
            )
    for ancestor in (resolved, *resolved.parents):
        if not ancestor.exists() or not ancestor.is_dir():
            continue
        if (ancestor / ".chain.lock").exists() or (
            (ancestor / "ledger").is_dir() and (ancestor / "state_snapshots").is_dir()
        ):
            raise V2FeederError(
                f"lane_dir resides inside a CLK-01 production directory: {str(root)!r}"
            )
    if not root.exists():
        return
    if not root.is_dir():
        raise V2FeederError(f"lane_dir is not a directory: {str(root)!r}")
    try:
        entries = list(root.iterdir())
    except OSError as exc:
        raise V2FeederError(f"lane_dir is unreadable: {str(root)!r}") from exc
    for entry in entries:
        if entry.is_symlink():
            raise V2FeederError(
                f"lane_dir entries must not be symlinks: {entry.name!r}"
            )
    allow_head_tmp = (
        allow_transient_head_tmp
        and (root / "records.jsonl").is_file()
        and not (root / "records.jsonl").is_symlink()
        and not _has_anchor_marker(root)
    )
    unexpected = sorted(
        entry.name
        for entry in entries
        if entry.name not in _ALLOWED_LANE_ENTRIES
        and not (
            allow_head_tmp
            and entry.name == _RECOVERABLE_HEAD_TMP
            and entry.is_file()
        )
    )
    if unexpected:
        raise V2FeederError(
            "lane_dir is not an isolated V2 lane directory; "
            f"unexpected entries: {unexpected}"
        )


# ---------------------------------------------------------------------------
# Calendar composition (C-SA-22 packages are published one year at a time)
# ---------------------------------------------------------------------------


def _require_date(value: object, field_name: str) -> date:
    if not isinstance(value, str) or not _SIGNAL_DATE_RE.fullmatch(value):
        raise V2FeederError(f"{field_name} must be YYYY-MM-DD")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise V2FeederError(f"{field_name} must be a real calendar date") from exc


def _merge_calendar_rule_map(
    merged: dict[str, Any],
    incoming: Mapping[str, Any],
    field_name: str,
) -> None:
    for key, value in incoming.items():
        if key in merged and merged[key] != value:
            raise V2FeederError(
                f"conflicting C-SA-22 {field_name} entry for {key}: "
                f"{merged[key]!r} != {value!r}"
            )
        merged[key] = value


def _parse_calendar_spec_entry(spec: object) -> tuple[dict[str, Any], dict[str, Any], date, date, str, str]:
    if not isinstance(spec, Mapping):
        raise V2FeederError("C-SA-22 calendar spec must be a mapping")
    rules = spec.get("rules")
    if not isinstance(rules, Mapping):
        raise V2FeederError("C-SA-22 calendar spec must carry a rules mapping")
    try:
        start_raw = str(rules["coverage_start_date"])
        end_raw = str(rules["coverage_end_date"])
        start = date.fromisoformat(start_raw)
        end = date.fromisoformat(end_raw)
    except (KeyError, TypeError, ValueError) as exc:
        raise V2FeederError("C-SA-22 calendar spec has invalid coverage dates") from exc
    if start > end:
        raise V2FeederError(
            f"C-SA-22 calendar coverage is inverted: {start.isoformat()} > {end.isoformat()}"
        )
    calendar_version = rules.get("calendar_version")
    if not isinstance(calendar_version, str) or not calendar_version.strip():
        raise V2FeederError("C-SA-22 calendar spec requires a non-empty calendar_version")
    spec_digest = spec.get("spec_digest")
    if not isinstance(spec_digest, str) or not spec_digest.strip():
        raise V2FeederError("C-SA-22 calendar spec requires a non-empty spec_digest")
    for name in _CALENDAR_RULE_MAP_KEYS:
        if name in rules and not isinstance(rules[name], Mapping):
            raise V2FeederError(f"C-SA-22 rule map {name!r} must be a mapping")
    return dict(spec), dict(rules), start, end, calendar_version, spec_digest


def compose_calendar_specs(specs: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Merge contiguous yearly C-SA-22 packages into one resolution spec.

    The published calendar packages each cover one calendar year. The V2
    signal needs 200 trailing sessions and at least 13 month-end sessions, so
    the feeder composes only packages whose date ranges are exactly contiguous.
    A gap is rejected instead of being silently treated as a trading range.
    """
    if not specs:
        raise V2FeederError("at least one C-SA-22 calendar spec is required")
    parsed = sorted(
        (_parse_calendar_spec_entry(item) for item in specs),
        key=lambda item: item[2],
    )
    first_spec, first_rules, first_start, first_end, _, _ = parsed[0]
    merged_rules = dict(first_rules)
    for name in _CALENDAR_RULE_MAP_KEYS:
        merged_rules[name] = dict(first_rules.get(name, {}))
    first_meta_keys = {key for key in first_rules if key not in _CALENDAR_META_KEYS}

    expected_start = first_start
    expected_end = first_end
    calendars: list[str] = []
    digests: list[str] = []
    for spec, rules, start, end, version, digest in parsed:
        if start != expected_start:
            raise V2FeederError(
                "C-SA-22 calendar coverage must be contiguous: "
                f"expected {expected_start.isoformat()}, got {start.isoformat()}"
            )
        meta_keys = {key for key in rules if key not in _CALENDAR_META_KEYS}
        if meta_keys != first_meta_keys:
            raise V2FeederError(
                "conflicting C-SA-22 rule keys across packages: "
                f"{sorted(meta_keys ^ first_meta_keys)}"
            )
        for key in first_meta_keys:
            if rules[key] != first_rules[key]:
                raise V2FeederError(
                    f"conflicting C-SA-22 rule configuration across packages: {key}"
                )
        for name in _CALENDAR_RULE_MAP_KEYS:
            _merge_calendar_rule_map(merged_rules[name], rules.get(name, {}), name)
        expected_start = end + timedelta(days=1)
        expected_end = max(expected_end, end)
        calendars.append(version)
        digests.append(digest)

    merged_rules["coverage_start_date"] = first_start.isoformat()
    merged_rules["coverage_end_date"] = expected_end.isoformat()
    merged_rules["calendar_version"] = "+".join(calendars)
    spec_digest = hashlib.sha256("|".join(digests).encode("utf-8")).hexdigest()
    return {
        "spec_dir": "+".join(str(item[0].get("spec_dir", "")) for item in parsed),
        "spec_digest": spec_digest,
        "rules": merged_rules,
    }


def _discover_calendar_bundles(parent: Path) -> list[Path]:
    """Return the published ``csa22-*`` bundle directories directly under ``parent``."""
    try:
        return sorted(
            path
            for path in parent.iterdir()
            if path.is_dir()
            and path.name.startswith("csa22-")
            and (path / "manifest.json").is_file()
        )
    except OSError as exc:
        raise V2FeederError(f"C-SA-22 calendar root is unreadable: {exc}") from exc


def _load_calendar_bundle(path: Path) -> dict[str, Any]:
    try:
        return load_spec(path)
    except (CalendarDigestError, OSError, ValueError, KeyError, TypeError) as exc:
        raise V2FeederError(f"C-SA-22 calendar spec rejected: {exc}") from exc


def load_calendar_spec(
    calendar_spec_dir: str | Path | Sequence[str | Path] | None = None,
) -> dict[str, Any]:
    """Load C-SA-22 packages from a bundle, a parent directory, or a sequence.

    ``None`` keeps the default behaviour of composing every contiguous
    ``csa22-*`` package under ``specs``. A parent directory such as ``specs`` is
    expanded to its contiguous bundle subdirectories, while an explicit
    single-year bundle is loaded as-is so its coverage limit still fails closed.
    """
    if calendar_spec_dir is None:
        root = Path(DEFAULT_SPEC_DIR).parent
        candidates = _discover_calendar_bundles(root)
        if not candidates:
            # A caller may point DEFAULT_SPEC_DIR at one self-contained package
            # whose directory name is not the published ``csa22-*`` convention.
            fallback = Path(DEFAULT_SPEC_DIR)
            if (fallback / "manifest.json").is_file():
                candidates = [fallback]
            else:
                raise V2FeederError(f"no C-SA-22 calendar packages found under {root.name}")
        return compose_calendar_specs(
            [_load_calendar_bundle(candidate) for candidate in candidates]
        )

    if isinstance(calendar_spec_dir, (str, Path)):
        requested: list[str | Path] = [calendar_spec_dir]
    else:
        try:
            requested = list(calendar_spec_dir)
        except TypeError as exc:
            raise V2FeederError(
                "calendar_spec_dir must be a path or a sequence of paths"
            ) from exc
    if not requested:
        raise V2FeederError("at least one C-SA-22 calendar package is required")

    bundle_paths: list[Path] = []
    seen: set[Path] = set()
    for item in requested:
        path = Path(item)
        if (path / "manifest.json").is_file():
            discovered = [path]
        elif path.is_dir():
            discovered = _discover_calendar_bundles(path)
            if not discovered:
                raise V2FeederError(f"no C-SA-22 calendar packages found under {path}")
        else:
            raise V2FeederError(f"C-SA-22 calendar package does not exist: {path}")
        for candidate in discovered:
            resolved = candidate.resolve()
            if resolved not in seen:
                seen.add(resolved)
                bundle_paths.append(candidate)
    loaded = [_load_calendar_bundle(path) for path in bundle_paths]
    if len(loaded) == 1:
        return loaded[0]
    return compose_calendar_specs(loaded)


def resolve_calendar_session(signal_date: str, calendar_spec: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve and require an open XNYS session for ``signal_date``."""
    _require_date(signal_date, "signal_date")
    try:
        session = resolve_session("XNYS", signal_date, spec=dict(calendar_spec))
    except (ValueError, KeyError) as exc:
        raise V2FeederError(f"signal_date calendar resolution failed: {exc}") from exc
    if not session.get("is_trading_day") or session.get("blocks_eligibility"):
        reason = session.get("reason") or session.get("session_state") or "not_trading"
        raise V2FeederError(f"signal_date is not an open XNYS session: {signal_date} ({reason})")
    return session


# ---------------------------------------------------------------------------
# Universe and payload handling
# ---------------------------------------------------------------------------


def _validate_symbol(symbol: object) -> str:
    """Return a safe single-filename symbol or raise ``V2FeederError``.

    Symbols come from frozen policy JSON, fixture payloads, and archive
    manifests, so they are untrusted filename components rather than display
    labels. Only a bounded alphanumeric stem is accepted.
    """
    if not isinstance(symbol, str) or not symbol:
        raise V2FeederError("symbol must be a non-empty string")
    if "\x00" in symbol or "/" in symbol or "\\" in symbol or symbol in (".", ".."):
        raise V2FeederError(f"invalid symbol filename: {symbol!r}")
    if not _SYMBOL_RE.fullmatch(symbol):
        raise V2FeederError(f"invalid symbol filename: {symbol!r}")
    if symbol.split(".", 1)[0].lower() == "manifest":
        raise V2FeederError(f"reserved symbol filename stem: {symbol!r}")
    return symbol


def _symbol_json_path(target_dir: Path, symbol: str) -> Path:
    """Build ``<target_dir>/<symbol>.json`` and prove it stays inside the directory."""
    _validate_symbol(symbol)
    candidate = target_dir / f"{symbol}.json"
    try:
        inside = candidate.resolve().parent == target_dir.resolve()
    except (OSError, RuntimeError) as exc:
        raise V2FeederError(f"symbol path is unresolvable: {symbol!r}") from exc
    if not inside:
        raise V2FeederError(f"symbol path escapes its directory: {symbol!r}")
    return candidate


def _load_policy(policy_path: str | Path | None) -> V2PolicySpec:
    try:
        return load_v2_policy(policy_path)
    except (OSError, ValueError) as exc:
        raise V2FeederError(f"V2 policy rejected: {exc}") from exc


def _validate_unique_symbols(raw_symbols: Sequence[object] | set[object]) -> tuple[str, ...]:
    """Validate symbol filenames and reject case-folding archive collisions."""
    validated: list[str] = []
    seen_folded: dict[str, str] = {}
    for raw in raw_symbols:
        symbol = _validate_symbol(raw)
        folded = symbol.casefold()
        previous = seen_folded.get(folded)
        if previous is not None and previous != symbol:
            raise V2FeederError(
                f"symbol filename case collision: {previous!r} vs {symbol!r}"
            )
        if previous is None:
            seen_folded[folded] = symbol
            validated.append(symbol)
    return tuple(validated)


def derive_required_symbols(spec: V2PolicySpec) -> tuple[str, ...]:
    """Return the deterministic union of every symbol the V2 signal reads."""
    if not isinstance(spec, V2PolicySpec):
        raise V2FeederError("spec must be a V2PolicySpec")
    raw_symbols: set[object] = set(spec.policy.momentum_pool)
    raw_symbols.add(spec.policy.cash_proxy)
    raw_symbols.add(spec.bucket_b_symbol)
    raw_symbols.update(symbol for symbol, _ in spec.policy.core_equity)
    raw_symbols.add(_HISTORY_SYMBOL)
    symbols = _validate_unique_symbols(raw_symbols)
    return tuple(sorted(symbols))


def validate_lookback_days(lookback_days: object) -> int:
    """Bound the live lookback so it always covers 200 sessions and 13 month-ends."""
    if isinstance(lookback_days, bool) or not isinstance(lookback_days, int):
        raise V2FeederError("lookback_days must be an integer")
    if lookback_days < MIN_LOOKBACK_DAYS or lookback_days > MAX_LOOKBACK_DAYS:
        raise V2FeederError(
            f"lookback_days must lie in [{MIN_LOOKBACK_DAYS}, {MAX_LOOKBACK_DAYS}]"
        )
    return lookback_days


class _PayloadIndex:
    """Index one raw Tiingo payload and validate selected rows through the feeder."""

    __slots__ = ("symbol", "raw_bytes", "signal_date", "_rows")

    def __init__(self, symbol: str, raw_bytes: bytes, signal_date: str) -> None:
        _validate_symbol(symbol)
        if not isinstance(raw_bytes, (bytes, bytearray)) or not raw_bytes:
            raise V2FeederError(f"tiingo_payload_empty:{symbol}")
        self.symbol = symbol
        self.raw_bytes = bytes(raw_bytes)
        self.signal_date = signal_date
        try:
            parsed = json.loads(self.raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise V2FeederError(f"tiingo_payload_invalid_json:{symbol}") from exc
        if not isinstance(parsed, list):
            raise V2FeederError(f"tiingo_payload_not_list:{symbol}")
        rows: dict[str, dict[str, Any]] = {}
        for row in parsed:
            if not isinstance(row, dict):
                continue
            raw_date = row.get("date")
            if not isinstance(raw_date, str) or len(raw_date) < 10:
                continue
            row_date = raw_date[:10]
            try:
                date.fromisoformat(row_date)
            except ValueError:
                continue
            # Causality: rows strictly after the signal date are not part of
            # the observation, so malformed or duplicate future rows cannot
            # affect (or fail) the build.
            if row_date > signal_date:
                continue
            if row_date in rows:
                raise V2FeederError(f"tiingo_duplicate_session:{symbol}:{row_date}")
            rows[row_date] = row
        self._rows = rows

    def has_session(self, session_date: str) -> bool:
        return session_date in self._rows

    def adjusted_close(
        self,
        session_date: str,
        calendar_session: Mapping[str, Any] | None,
    ) -> tuple[float, Decimal]:
        row = self._rows.get(session_date)
        if row is None:
            raise V2FeederError(f"tiingo_session_missing:{self.symbol}:{session_date}")
        # Reuse the CLK-01 row validator without re-parsing the full payload for
        # every historical session. The single-row payload keeps the same
        # timestamp, corporate-action, and positive-adjClose checks.
        single_row = json.dumps(
            [row], ensure_ascii=False, separators=(",", ":"), allow_nan=True
        ).encode("utf-8")
        try:
            selected = select_tiingo_adj_close_row(
                single_row,
                session_date,
                calendar_session=calendar_session,
            )
        except ValueError as exc:
            raise V2FeederError(
                f"tiingo_row_invalid:{self.symbol}:{session_date}:{exc}"
            ) from exc
        _validate_corporate_actions(selected, self.symbol, session_date)
        try:
            value = Decimal(str(selected["adjClose"]))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise V2FeederError(
                f"tiingo_adjclose_invalid:{self.symbol}:{session_date}"
            ) from exc
        if not value.is_finite() or value <= 0:
            raise V2FeederError(f"tiingo_adjclose_invalid:{self.symbol}:{session_date}")
        return float(value), value


def _validate_corporate_actions(row: Mapping[str, Any], symbol: str, session_date: str) -> None:
    # Key membership, not ``row.get(...) is not None``: an explicit JSON null
    # is a malformed corporate-action value, not an omitted field.
    present = {
        field_name: field_name in row
        for field_name in ("divCash", "splitFactor")
    }
    if present["divCash"] != present["splitFactor"]:
        raise V2FeederError(
            f"tiingo_corporate_action_missing:{symbol}:{session_date}:"
            "divCash and splitFactor must be supplied together"
        )
    if not present["divCash"]:
        # Total-return-only payloads may omit corporate-action fields; when
        # either field is present, both must be present and valid.
        return
    for field_name in ("divCash", "splitFactor"):
        raw = row.get(field_name)
        if isinstance(raw, bool):
            raise V2FeederError(
                f"tiingo_corporate_action_invalid:{symbol}:{session_date}:{field_name}"
            )
        try:
            value = Decimal(str(raw))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise V2FeederError(
                f"tiingo_corporate_action_invalid:{symbol}:{session_date}:{field_name}"
            ) from exc
        if not value.is_finite():
            raise V2FeederError(
                f"tiingo_corporate_action_invalid:{symbol}:{session_date}:{field_name}"
            )
        if field_name == "splitFactor" and value <= 0:
            raise V2FeederError(
                f"tiingo_corporate_action_invalid:{symbol}:{session_date}:{field_name}"
            )
        if field_name == "divCash" and value < 0:
            raise V2FeederError(
                f"tiingo_corporate_action_invalid:{symbol}:{session_date}:{field_name}"
            )


def load_payloads(
    *,
    symbols: Sequence[str],
    signal_date: str,
    fixtures_dir: str | Path | None = None,
    adapter: object | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
) -> dict[str, bytes]:
    """Read fixture bytes or fetch read-only Tiingo bytes for every symbol."""
    _require_date(signal_date, "signal_date")
    validated_symbols = _validate_unique_symbols(symbols)
    payloads: dict[str, bytes] = {}
    fixture_root = Path(fixtures_dir) if fixtures_dir is not None else None
    active_fixture_dir: Path | None = None
    if fixture_root is not None:
        if fixture_root.is_symlink() or not fixture_root.is_dir():
            raise V2FeederError("fixtures_dir does not exist")
        date_dir = fixture_root / signal_date
        if date_dir.is_symlink():
            raise V2FeederError(f"fixture directory must not be a symlink: {signal_date}")
        if date_dir.exists():
            if not date_dir.is_dir():
                raise V2FeederError(f"fixture date path is not a directory: {signal_date}")
            active_fixture_dir = date_dir
        else:
            active_fixture_dir = fixture_root

    fetcher = adapter if adapter is not None else (None if fixture_root else TiingoDailyAdapter())
    bounded_lookback = validate_lookback_days(lookback_days)
    for symbol in validated_symbols:
        if active_fixture_dir is not None:
            selected_path = _symbol_json_path(active_fixture_dir, symbol)
            if selected_path.is_symlink():
                raise V2FeederError(f"fixture file must not be a symlink: {symbol}")
            if not selected_path.is_file():
                raise V2FeederError(f"fixture_missing:{symbol}:{signal_date}")
            try:
                raw = selected_path.read_bytes()
            except OSError as exc:
                raise V2FeederError(f"fixture_unreadable:{symbol}") from exc
        else:
            try:
                raw = _fetch_adjusted_close(
                    fetcher,
                    symbol,
                    signal_date,
                    lookback_days=bounded_lookback,
                )
            except V2FeederError:
                raise
            except LiveFeederError as exc:
                raise V2FeederError(
                    f"live_fetch_failed:{symbol}:{exc.reason_code}"
                ) from exc
            except Exception as exc:  # fail closed on any source/transport failure
                raise V2FeederError(
                    f"live_fetch_failed:{symbol}:{type(exc).__name__}"
                ) from exc
        if not isinstance(raw, (bytes, bytearray)) or not raw:
            raise V2FeederError(f"payload_empty:{symbol}")
        payloads[symbol] = bytes(raw)
    return payloads


def _fetch_adjusted_close(
    adapter: object | None,
    symbol: str,
    signal_date: str,
    *,
    lookback_days: int,
) -> bytes:
    if adapter is None:
        raise V2FeederError("no_fixture_or_adapter_for_live_fetch")
    fetch = getattr(adapter, "fetch_bytes_for_session", None)
    if not callable(fetch):
        raise V2FeederError("adapter_missing_fetch_bytes_for_session")
    try:
        signature = inspect.signature(fetch)
    except (TypeError, ValueError) as exc:
        raise V2FeederError("adapter_signature_uninspectable") from exc
    supports_price_field = "price_field" in signature.parameters or any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD
        for parameter in signature.parameters.values()
    )
    if not supports_price_field:
        raise V2FeederError("adapter_missing_price_field_adj_close")
    return fetch(
        symbol,
        signal_date,
        lookback_days=lookback_days,
        price_field="adjClose",
    )


# ---------------------------------------------------------------------------
# Causal series construction
# ---------------------------------------------------------------------------


def _calendar_coverage_bounds(calendar_spec: Mapping[str, Any]) -> tuple[date, date]:
    try:
        rules = calendar_spec["rules"]
        coverage_start = date.fromisoformat(str(rules["coverage_start_date"]))
        coverage_end = date.fromisoformat(str(rules["coverage_end_date"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise V2FeederError("C-SA-22 calendar spec has no usable coverage window") from exc
    if coverage_start > coverage_end:
        raise V2FeederError("C-SA-22 calendar spec has an inverted coverage window")
    return coverage_start, coverage_end


def _trailing_xnys_sessions(
    signal_date: str,
    count: int,
    calendar_spec: Mapping[str, Any],
) -> tuple[str, ...]:
    if count <= 0:
        raise V2FeederError("session count must be positive")
    coverage_start, coverage_end = _calendar_coverage_bounds(calendar_spec)
    resolve_calendar_session(signal_date, calendar_spec)
    sessions = [signal_date]
    cursor = signal_date
    while len(sessions) < count:
        previous = resolve_previous_trading_date(dict(calendar_spec), "XNYS", cursor)
        if previous is None:
            raise V2FeederError(
                f"insufficient_xnys_history:{signal_date}: need {count} sessions"
            )
        prev_day = _require_date(previous, "session_date")
        if prev_day < coverage_start or prev_day > coverage_end:
            raise V2FeederError(
                f"insufficient_xnys_history:{signal_date}: need {count} sessions within coverage"
            )
        resolve_calendar_session(previous, calendar_spec)
        sessions.append(previous)
        cursor = previous
    return tuple(reversed(sessions))


def _completed_month_end_sessions(
    signal_date: str,
    calendar_spec: Mapping[str, Any],
) -> tuple[str, ...]:
    """Return every completed month-end XNYS session <= signal_date."""
    coverage_start, coverage_end = _calendar_coverage_bounds(calendar_spec)
    signal_day = date.fromisoformat(signal_date)
    if signal_day < coverage_start or signal_day > coverage_end:
        raise V2FeederError("signal_date is outside C-SA-22 calendar coverage")

    month_ends: list[str] = []
    year, month = coverage_start.year, coverage_start.month
    while (year, month) <= (signal_day.year, signal_day.month):
        last_day = _calendar.monthrange(year, month)[1]
        month_end = date(year, month, last_day)
        probe_end = min(month_end, coverage_end)
        candidate = probe_end
        resolved_trading_day = False
        while candidate >= coverage_start and candidate.month == month:
            try:
                session = resolve_session("XNYS", candidate.isoformat(), spec=dict(calendar_spec))
            except (ValueError, KeyError) as exc:
                raise V2FeederError(f"month_end_calendar_failed:{candidate.isoformat()}") from exc
            if session.get("is_trading_day") and not session.get("blocks_eligibility"):
                resolved_trading_day = True
                if probe_end < month_end and candidate <= signal_day:
                    raise V2FeederError(
                        f"month_end_calendar_failed:{(coverage_end + timedelta(days=1)).isoformat()}"
                    )
                if candidate <= signal_day:
                    month_ends.append(candidate.isoformat())
                break
            candidate -= timedelta(days=1)
        if not resolved_trading_day and probe_end < month_end:
            raise V2FeederError(
                f"month_end_calendar_failed:{(coverage_end + timedelta(days=1)).isoformat()}"
            )
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    if not month_ends:
        raise V2FeederError(f"no_completed_month_end_sessions:{signal_date}")
    return tuple(month_ends)


def _next_strategy_prior(
    prior: bool,
    *,
    signal_date: str,
    risk_on: bool,
    calendar_spec: Mapping[str, Any],
) -> bool:
    """Carry the monthly strategy state: only a month-end decision replaces it.

    Daily records keep logging their own ``regime.risk_on`` for monitoring, but
    the frozen rule holds the prior from the last month-end decision.
    """
    if _completed_month_end_sessions(signal_date, calendar_spec)[-1] == signal_date:
        return risk_on
    return prior


@dataclass(frozen=True)
class V2FeederInputs:
    """Causally derived inputs and their normalized archive representation."""

    signal_date: str
    required_symbols: tuple[str, ...]
    payloads: Mapping[str, bytes]
    spy_daily_closes: tuple[float, ...]
    spy_daily_closes_text: tuple[str, ...]
    spy_sessions: tuple[str, ...]
    monthly_total_returns: Mapping[str, tuple[float, ...]]
    monthly_total_returns_text: Mapping[str, tuple[str, ...]]
    month_end_sessions: tuple[str, ...]
    signal_calendar_session: Mapping[str, Any]


def _decimal_text(value: Decimal) -> str:
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def build_v2_feeder_inputs(
    *,
    signal_date: str,
    spec: V2PolicySpec,
    payloads: Mapping[str, bytes],
    calendar_spec: Mapping[str, Any] | None = None,
) -> V2FeederInputs:
    """Derive ``spy_daily_closes`` and ``monthly_total_returns`` from raw bytes.

    ``spy_daily_closes`` always ends on ``signal_date``. Monthly returns use the
    latest completed month-end session ``<= signal_date``: a mid-month signal
    date therefore stops at the prior month-end, while a signal date that is
    itself the month-end includes that month.
    """
    calendar = dict(calendar_spec) if calendar_spec is not None else load_calendar_spec()
    signal_session = resolve_calendar_session(signal_date, calendar)
    symbols = derive_required_symbols(spec)
    missing = sorted(set(symbols) - set(payloads))
    if missing:
        raise V2FeederError(f"payload_symbols_missing: {missing}")
    indexes = {
        symbol: _PayloadIndex(symbol, payloads[symbol], signal_date)
        for symbol in symbols
    }
    for symbol in symbols:
        # Every symbol, including SPY and non-SPY symbols on a mid-month
        # signal date, must pass the same session-row validation the live
        # Tiingo adapter applies (timestamp, corporate actions, adjClose).
        indexes[symbol].adjusted_close(signal_date, signal_session)

    sma_window = spec.policy.sma_window
    spy_sessions = _trailing_xnys_sessions(signal_date, sma_window, calendar)
    spy_values: list[float] = []
    spy_text: list[str] = []
    for session_date in spy_sessions:
        calendar_session = resolve_session("XNYS", session_date, spec=calendar)
        value, decimal_value = indexes[_HISTORY_SYMBOL].adjusted_close(
            session_date, calendar_session
        )
        if not math.isfinite(value) or value <= 0:
            raise V2FeederError(f"spy_close_invalid:{session_date}")
        spy_values.append(value)
        spy_text.append(_decimal_text(decimal_value))

    max_lookback = max(spec.policy.momentum_lookbacks)
    required_month_ends = max_lookback + 1
    all_month_ends = _completed_month_end_sessions(signal_date, calendar)
    if len(all_month_ends) < required_month_ends:
        raise V2FeederError(
            "insufficient_completed_month_ends: "
            f"need {required_month_ends}, got {len(all_month_ends)}"
        )
    month_end_sessions = all_month_ends[-required_month_ends:]

    monthly_returns: dict[str, tuple[float, ...]] = {}
    monthly_returns_text: dict[str, tuple[str, ...]] = {}
    for symbol in symbols:
        closes: list[float] = []
        for session_date in month_end_sessions:
            calendar_session = resolve_session("XNYS", session_date, spec=calendar)
            value, _ = indexes[symbol].adjusted_close(session_date, calendar_session)
            if not math.isfinite(value) or value <= 0:
                raise V2FeederError(f"month_end_close_invalid:{symbol}:{session_date}")
            closes.append(value)
        returns = tuple(
            closes[index] / closes[index - 1] - 1.0
            for index in range(1, len(closes))
        )
        for value in returns:
            if not math.isfinite(value) or value <= -1.0:
                raise V2FeederError(f"monthly_return_invalid:{symbol}")
        monthly_returns[symbol] = returns
        monthly_returns_text[symbol] = tuple(repr(value) for value in returns)

    return V2FeederInputs(
        signal_date=signal_date,
        required_symbols=symbols,
        payloads={symbol: payloads[symbol] for symbol in symbols},
        spy_daily_closes=tuple(spy_values),
        spy_daily_closes_text=tuple(spy_text),
        spy_sessions=spy_sessions,
        monthly_total_returns=monthly_returns,
        monthly_total_returns_text=monthly_returns_text,
        month_end_sessions=month_end_sessions,
        signal_calendar_session=signal_session,
    )


# ---------------------------------------------------------------------------
# Lane continuity and candidate construction
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _LaneState:
    lane: V2ShadowLane | None
    records: tuple[dict[str, Any], ...]
    count: int
    last_signal_date: str
    prev_record_sha256: str
    spec_digest: str
    prior_regime_risk_on: bool | None


def _lane_files_present(lane_dir: Path) -> bool:
    return (lane_dir / "records.jsonl").exists() or (lane_dir / "head.json").exists()


def _read_verified_records_readonly(
    root: Path,
) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
    """Verify a lane strictly read-only and return ``(records, head)``.

    ``V2ShadowLane.verify_chain`` opens ``lock`` in ``a+`` mode through
    ``_locked()``. Dry-run, replay, and pre-append inspection must work on a
    read-only copy, so this helper never opens or creates ``lock``. It reuses
    the lane's envelope/payload verifiers and checks exact head parity without
    repairing a stale head or adding a missing trailing newline.
    """
    head_path = root / "head.json"
    if head_path.is_symlink():
        raise V2FeederError("lane head path must not be a symlink")
    if not head_path.is_file():
        raise V2FeederError("lane_head_missing")
    try:
        head = _load_json_object(head_path.read_bytes(), "lane head")
    except OSError as exc:
        raise V2FeederError("lane head is unreadable") from exc
    chain_id = head.get("chain_id")
    validate_chain_id(chain_id)

    records_path = root / "records.jsonl"
    if records_path.is_symlink():
        raise V2FeederError("lane records path must not be a symlink")
    records_bytes = b""
    if records_path.exists():
        if not records_path.is_file():
            raise V2FeederError("lane records path is not a file")
        try:
            records_bytes = records_path.read_bytes()
        except OSError as exc:
            raise V2FeederError("lane records are unreadable") from exc
    try:
        text = records_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise V2FeederError("lane records are not UTF-8") from exc

    records: list[dict[str, Any]] = []
    previous = GENESIS_PREV
    last_signal_date = ""
    spec_digest = ""
    for number, line in enumerate(text.split("\n"), start=1):
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError as exc:
            raise V2FeederError(f"lane record {number} is not valid JSON") from exc
        if not isinstance(entry, dict):
            raise V2FeederError(f"lane record {number} must be an object")
        envelope = entry.get("envelope")
        payload = entry.get("payload")
        if not isinstance(envelope, Mapping) or not isinstance(payload, Mapping):
            raise V2FeederError(f"lane record {number} must carry envelope and payload objects")
        try:
            verify_envelope(envelope, expected_chain_id=chain_id)
            verify_payload(payload, envelope)
        except V2LaneError as exc:
            raise V2FeederError(f"lane record {number} is invalid: {exc}") from exc
        if envelope["prev_record_sha256"] != previous:
            raise V2FeederError(f"lane record {number} breaks the hash chain")
        if last_signal_date and envelope["signal_date"] <= last_signal_date:
            raise V2FeederError(f"lane record {number} signal_date is not increasing")
        if spec_digest and envelope["spec_digest"] != spec_digest:
            raise V2FeederError(f"lane record {number} changes spec_digest")
        previous = envelope["envelope_sha256"]
        last_signal_date = envelope["signal_date"]
        spec_digest = envelope["spec_digest"]
        records.append({"envelope": dict(envelope), "payload": dict(payload)})

    expected = _head_from_verified_records(records, chain_id)
    if not _head_matches_exact(head, expected):
        raise V2FeederError("lane head does not match the records")

    anchor_path = root / "anchor.json"
    proof_path = root / "records.jsonl.ots"
    if anchor_path.is_symlink() or proof_path.is_symlink():
        raise V2FeederError("lane anchor files must not be symlinks")
    has_anchor = anchor_path.exists()
    has_proof = proof_path.exists()
    if has_anchor != has_proof:
        raise V2FeederError(
            "lane must contain both anchor.json and records.jsonl.ots or neither"
        )
    if has_anchor:
        if not anchor_path.is_file() or not proof_path.is_file():
            raise V2FeederError("lane anchor pair must be regular files")
        try:
            anchor = _load_json_object(anchor_path.read_bytes(), "lane anchor")
            proof_bytes = proof_path.read_bytes()
        except OSError as exc:
            raise V2FeederError("lane anchor is unreadable") from exc
        record_count = anchor.get("record_count")
        if isinstance(record_count, bool) or not isinstance(record_count, int) or record_count != len(records):
            raise V2FeederError("anchor record count does not match the records")
        if anchor.get("last_envelope_sha256") != expected["last_envelope_sha256"]:
            raise V2FeederError("anchor last envelope hash does not match the records")
        records_sha256 = hashlib.sha256(records_bytes).hexdigest()
        if anchor.get("records_sha256") != records_sha256:
            raise V2FeederError("records file no longer matches the anchor")
        if anchor.get("proof_sha256") != hashlib.sha256(proof_bytes).hexdigest():
            raise V2FeederError("OTS proof bytes no longer match the anchor")
        ok, meta = verify_ots_bytes(proof_bytes, records_sha256)
        if not ok:
            raise V2FeederError(f"OTS proof rejected: {meta}")
    _verify_archive_directory_dates(root, records)
    return tuple(records), head


def _verify_archive_directory_dates(
    root: Path,
    records: Sequence[Mapping[str, Any]],
) -> set[str]:
    """Ensure ``<lane_dir>/archive`` is non-symlinked and matches record dates 1:1."""
    signal_dates = [str(record["envelope"]["signal_date"]) for record in records]
    archive_root = root / "archive"
    archive_dates: set[str] = set()
    if archive_root.is_symlink():
        raise V2FeederError("lane archive path must not be a symlink")
    if archive_root.exists():
        if not archive_root.is_dir():
            raise V2FeederError("lane archive path is not a directory")
        try:
            if archive_root.resolve().parent != root.resolve():
                raise V2FeederError("lane archive escapes lane_dir")
            archive_entries = list(archive_root.iterdir())
        except OSError as exc:
            raise V2FeederError("lane archive is unreadable") from exc
        for entry in archive_entries:
            name = entry.name
            if entry.is_symlink() or not entry.is_dir() or not _SIGNAL_DATE_RE.fullmatch(name):
                raise V2FeederError(f"archive_entry_invalid:{name}")
            try:
                date.fromisoformat(name)
            except ValueError as exc:
                raise V2FeederError(f"archive_entry_invalid:{name}") from exc
            archive_dates.add(name)
    if archive_dates != set(signal_dates):
        missing = sorted(set(signal_dates) - archive_dates)
        orphaned = sorted(archive_dates - set(signal_dates))
        raise V2FeederError(
            "lane archives do not match the records: "
            f"missing={missing}, orphaned={orphaned}"
        )
    return archive_dates


def _head_from_verified_records(
    records: Sequence[Mapping[str, Any]],
    chain_id: str,
) -> dict[str, Any]:
    """Reconstruct the lane head from already-verified records, without writing."""
    if not records:
        return {
            "chain_id": chain_id,
            "count": 0,
            "last_envelope_sha256": GENESIS_PREV_RECORD_SHA256,
            "last_signal_date": "",
            "spec_digest": "",
        }
    last = records[-1]["envelope"]
    return {
        "chain_id": chain_id,
        "count": len(records),
        "last_envelope_sha256": last["envelope_sha256"],
        "last_signal_date": last["signal_date"],
        "spec_digest": last["spec_digest"],
    }


def _head_matches_exact(actual: Mapping[str, Any], expected: Mapping[str, Any]) -> bool:
    """Compare head dicts strictly so booleans (``true``) never equal integers (``1``)."""
    count = actual.get("count")
    if isinstance(count, bool) or not isinstance(count, int) or count != expected["count"]:
        return False
    return (
        set(actual.keys()) == set(expected.keys())
        and actual.get("chain_id") == expected["chain_id"]
        and actual.get("last_envelope_sha256") == expected["last_envelope_sha256"]
        and actual.get("last_signal_date") == expected["last_signal_date"]
        and actual.get("spec_digest") == expected["spec_digest"]
    )


def _read_lane_state(
    lane_dir: str | Path | None,
    chain_id: str | None,
) -> _LaneState:
    """Read and verify an existing lane without writing, or return a genesis state."""
    if lane_dir is None:
        return _LaneState(
            lane=None,
            records=(),
            count=0,
            last_signal_date="",
            prev_record_sha256=GENESIS_PREV_RECORD_SHA256,
            spec_digest="",
            prior_regime_risk_on=None,
        )
    root = Path(lane_dir)
    _assert_valid_v2_lane_directory(root)
    if not _lane_files_present(root):
        if any(
            (root / name).exists()
            for name in ("anchor.json", "records.jsonl.ots", "archive")
        ):
            raise V2FeederError(
                "lane_dir contains anchor or archive files without records.jsonl or head.json"
            )
        return _LaneState(
            lane=None,
            records=(),
            count=0,
            last_signal_date="",
            prev_record_sha256=GENESIS_PREV_RECORD_SHA256,
            spec_digest="",
            prior_regime_risk_on=None,
        )

    records, head = _read_verified_records_readonly(root)
    lane_chain_id = str(head["chain_id"])
    if chain_id is not None:
        validate_chain_id(chain_id)
        if lane_chain_id != chain_id:
            raise V2FeederError(
                f"chain_id does not match existing lane: {chain_id!r} != {lane_chain_id!r}"
            )
    validate_chain_id(lane_chain_id)
    lane = V2ShadowLane(root, chain_id=lane_chain_id)
    if not records:
        return _LaneState(
            lane=lane,
            records=(),
            count=0,
            last_signal_date="",
            prev_record_sha256=GENESIS_PREV_RECORD_SHA256,
            spec_digest="",
            prior_regime_risk_on=None,
        )
    last = records[-1]["envelope"]
    regime = last.get("regime")
    if not isinstance(regime, Mapping) or not isinstance(regime.get("risk_on"), bool):
        raise V2FeederError("last lane record has no boolean regime.risk_on")
    return _LaneState(
        lane=lane,
        records=records,
        count=len(records),
        last_signal_date=str(last["signal_date"]),
        prev_record_sha256=str(last["envelope_sha256"]),
        spec_digest=str(last["spec_digest"]),
        prior_regime_risk_on=bool(regime["risk_on"]),
    )


def _resolve_continuity(
    state: _LaneState,
    *,
    signal_date: str,
    spec_digest: str,
    prior_regime_risk_on: bool | None,
) -> tuple[bool, str]:
    if state.count == 0:
        if not isinstance(prior_regime_risk_on, bool):
            raise V2FeederError(
                "prior_regime_risk_on is required for a genesis record; "
                "the feeder never silently defaults it"
            )
        return prior_regime_risk_on, GENESIS_PREV_RECORD_SHA256
    if signal_date <= state.last_signal_date:
        raise V2FeederError(
            "signal_date must strictly increase: "
            f"{signal_date} <= lane head {state.last_signal_date}"
        )
    if spec_digest != state.spec_digest:
        raise V2FeederError("spec_digest does not match the existing lane")
    inferred = state.prior_regime_risk_on
    if not isinstance(inferred, bool):
        raise V2FeederError("lane head has no boolean regime.risk_on")
    if prior_regime_risk_on is not None and prior_regime_risk_on is not inferred:
        raise V2FeederError(
            "prior_regime_risk_on mismatch: caller supplied "
            f"{prior_regime_risk_on}, lane head carries {inferred}"
        )
    return inferred, state.prev_record_sha256


def _assert_shadow_invariants(candidate: V2ShadowCandidate) -> None:
    record = candidate.record
    if record.get("clock_started") is not False:
        raise V2FeederError("candidate clock_started must be false")
    if record.get("orders_placed") != 0:
        raise V2FeederError("candidate orders_placed must be 0")
    if record.get("kelly_applied") is not False:
        raise V2FeederError("candidate kelly_applied must be false")


@dataclass(frozen=True)
class V2FeederPlan:
    """A verified candidate ready to print or append."""

    spec: V2PolicySpec
    inputs: V2FeederInputs
    candidate: V2ShadowCandidate
    envelope: V2ShadowEnvelope
    prior_regime_risk_on: bool
    prev_record_sha256: str
    state: _LaneState
    chain_id: str
    recorded_at_utc: str | None
    code_digest: str | None


def build_v2_feeder_plan(
    *,
    signal_date: str,
    lane_dir: str | Path | None = None,
    chain_id: str = DEFAULT_CHAIN_ID,
    policy_path: str | Path | None = None,
    spec: V2PolicySpec | None = None,
    payloads: Mapping[str, bytes] | None = None,
    fixtures_dir: str | Path | None = None,
    adapter: object | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    calendar_spec: Mapping[str, Any] | None = None,
    calendar_spec_dir: str | Path | Sequence[str | Path] | None = None,
    prior_regime_risk_on: bool | None = None,
    recorded_at_utc: str | None = None,
    code_digest: str | None = None,
) -> V2FeederPlan:
    """Build a read-only candidate after calendar, continuity, and safety checks."""
    if lane_dir is not None:
        # Reject a CLK-01 or unrelated directory before loading anything or
        # creating even an archive staging directory.
        _assert_valid_v2_lane_directory(Path(lane_dir))
    resolved_chain = validate_chain_id(chain_id)
    policy = spec if spec is not None else _load_policy(policy_path)
    calendar = (
        dict(calendar_spec)
        if calendar_spec is not None
        else load_calendar_spec(calendar_spec_dir)
    )
    resolve_calendar_session(signal_date, calendar)
    symbols = derive_required_symbols(policy)
    state = _read_lane_state(lane_dir, resolved_chain)
    if lane_dir is not None and state.records and state.lane is not None:
        archive_root = Path(lane_dir) / "archive"
        # Fold the lane to the strategy state: the genesis prior declared in the
        # first archive manifest, replaced only at month-end decision records.
        strategy_prior: bool | None = None
        for index, record in enumerate(state.records):
            envelope = record["envelope"]
            rec_date = str(envelope["signal_date"])
            _, manifest = _verify_archive_payloads(
                archive_root / rec_date,
                signal_date=rec_date,
                spec=policy,
                chain_id=state.lane.chain_id,
            )
            if index == 0:
                strategy_prior = manifest.get("prior_regime_risk_on")
                if not isinstance(strategy_prior, bool):
                    raise V2FeederError(f"archive_prior_regime_missing:{rec_date}")
            strategy_prior = _next_strategy_prior(
                strategy_prior,
                signal_date=rec_date,
                risk_on=bool(envelope["regime"]["risk_on"]),
                calendar_spec=calendar,
            )
        state = replace(state, prior_regime_risk_on=strategy_prior)
    prior, prev_hash = _resolve_continuity(
        state,
        signal_date=signal_date,
        spec_digest=policy.spec_digest,
        prior_regime_risk_on=prior_regime_risk_on,
    )
    if payloads is None:
        payloads = load_payloads(
            symbols=symbols,
            signal_date=signal_date,
            fixtures_dir=fixtures_dir,
            adapter=adapter,
            lookback_days=lookback_days,
        )
    inputs = build_v2_feeder_inputs(
        signal_date=signal_date,
        spec=policy,
        payloads=payloads,
        calendar_spec=calendar,
    )
    candidate = build_v2_shadow_candidate(
        spec=policy,
        signal_date=signal_date,
        monthly_total_returns=inputs.monthly_total_returns,
        spy_daily_closes=inputs.spy_daily_closes,
        prior_regime_risk_on=prior,
        prev_record_sha256=prev_hash,
        code_digest=code_digest,
        recorded_at_utc=recorded_at_utc,
        chain_id=resolved_chain,
    )
    _assert_shadow_invariants(candidate)
    if candidate.record.get("is_valid") is not True:
        reasons = candidate.record.get("reason_codes", [])
        raise V2FeederError(f"candidate_is_invalid: {list(reasons)}")
    envelope = candidate.to_ledger_envelope()
    verify_v2_shadow_envelope(envelope.envelope)
    if envelope.envelope.get("chain_id") != resolved_chain:
        raise V2FeederError("envelope chain_id mismatch")
    if envelope.envelope.get("signal_date") != signal_date:
        raise V2FeederError("envelope signal_date mismatch")
    if envelope.envelope.get("spec_digest") != policy.spec_digest:
        raise V2FeederError("envelope spec_digest mismatch")
    if envelope.envelope.get("prev_record_sha256") != prev_hash:
        raise V2FeederError("envelope prev_record_sha256 mismatch")
    return V2FeederPlan(
        spec=policy,
        inputs=inputs,
        candidate=candidate,
        envelope=envelope,
        prior_regime_risk_on=prior,
        prev_record_sha256=prev_hash,
        state=state,
        chain_id=resolved_chain,
        recorded_at_utc=recorded_at_utc,
        code_digest=code_digest,
    )


# ---------------------------------------------------------------------------
# Atomic archive
# ---------------------------------------------------------------------------


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(
        dict(payload),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _fsync_directory(path: Path) -> None:
    """Persist a directory entry, propagating failures as ``V2FeederError``.

    ``shadow.v2_lane.anchor_records`` deliberately lets directory-sync errors
    surface. Silently ignoring ``EIO``/``ENOSPC``/``EROFS`` here could commit a
    record whose archive directory entry never became durable.
    """
    try:
        descriptor = os.open(path, os.O_RDONLY)
    except OSError as exc:
        raise V2FeederError(f"directory fsync open failed: {path}") from exc
    try:
        os.fsync(descriptor)
    except OSError as exc:
        raise V2FeederError(f"directory fsync failed: {path}") from exc
    finally:
        try:
            os.close(descriptor)
        except OSError as exc:
            raise V2FeederError(f"directory fsync close failed: {path}") from exc


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()
    _fsync_directory(path.parent)


def _archive_manifest(plan: V2FeederPlan) -> dict[str, Any]:
    inputs = plan.inputs
    return {
        "schema": ARCHIVE_SCHEMA,
        "signal_date": inputs.signal_date,
        "spec_digest": plan.spec.spec_digest,
        "policy_id": plan.spec.policy.policy_id,
        "policy_digest": plan.spec.policy.policy_digest(),
        "chain_id": plan.chain_id,
        "required_symbols": list(inputs.required_symbols),
        "payload_sha256": {
            symbol: hashlib.sha256(inputs.payloads[symbol]).hexdigest()
            for symbol in inputs.required_symbols
        },
        "normalized_inputs": {
            "spy_daily_closes": list(inputs.spy_daily_closes_text),
            "spy_sessions": list(inputs.spy_sessions),
            "monthly_total_returns": {
                symbol: list(inputs.monthly_total_returns_text[symbol])
                for symbol in inputs.required_symbols
            },
            "month_end_sessions": list(inputs.month_end_sessions),
        },
        "prior_regime_risk_on": plan.prior_regime_risk_on,
        "prev_record_sha256": plan.prev_record_sha256,
        "recorded_at_utc": plan.recorded_at_utc,
        "code_digest": plan.code_digest,
    }


def _stage_archive(lane_dir: Path, plan: V2FeederPlan) -> tuple[Path, Path]:
    lane_existed = lane_dir.exists()
    archive_root = lane_dir / "archive"
    archive_existed = archive_root.exists()
    if archive_root.is_symlink():
        raise V2FeederError("lane archive path must not be a symlink")
    if archive_existed and archive_root.resolve().parent != lane_dir.resolve():
        raise V2FeederError("lane archive escapes lane_dir")
    final_dir = archive_root / plan.inputs.signal_date
    if final_dir.exists():
        raise V2FeederError(
            f"archive_already_exists:{plan.inputs.signal_date}; refusing to overwrite"
        )
    staging = archive_root / f".staging-{plan.inputs.signal_date}-{uuid.uuid4().hex}"
    try:
        archive_root.mkdir(parents=True, exist_ok=True)
        staging.mkdir(mode=0o700)
        for symbol in plan.inputs.required_symbols:
            _atomic_write_bytes(
                _symbol_json_path(staging, symbol),
                plan.inputs.payloads[symbol],
            )
        manifest = _archive_manifest(plan)
        _atomic_write_bytes(staging / "manifest.json", _canonical_json_bytes(manifest))
        _fsync_directory(staging)
        _fsync_directory(archive_root)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        if not archive_existed:
            _prune_empty_directory(archive_root)
        if not lane_existed:
            _prune_empty_directory(lane_dir)
        raise
    return staging, final_dir


def _publish_archive(staging: Path, final_dir: Path) -> None:
    if final_dir.exists():
        raise V2FeederError(f"archive_already_exists:{final_dir.name}")
    os.replace(staging, final_dir)
    try:
        _fsync_directory(final_dir.parent)
    except BaseException:
        # Preserve atomicity cleanly: ``final_dir`` was just renamed from our
        # staging directory prior to any ledger append, so delete it if the
        # parent directory durability sync failed.
        shutil.rmtree(final_dir, ignore_errors=True)
        raise


def _prune_empty_directory(path: Path) -> None:
    try:
        path.rmdir()
    except OSError:
        pass


def _lane_signal_marker_present(lane_dir: Path, signal_date: str) -> bool:
    """Return True when records.jsonl already carries this signal date.

    Used only after ``lane.append`` raises: if the record write was durable
    before the failure, the just-published archive must be kept. An unreadable
    or unparsable records file is treated as ambiguous and kept.
    """
    records_path = lane_dir / "records.jsonl"
    if not records_path.exists():
        return False
    try:
        text = records_path.read_text(encoding="utf-8")
    except OSError:
        return True
    for line in text.split("\n"):
        if not line.strip():
            continue
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            return True
        if not isinstance(entry, dict):
            continue
        envelope = entry.get("envelope")
        if isinstance(envelope, dict) and envelope.get("signal_date") == signal_date:
            return True
    return False


# ---------------------------------------------------------------------------
# Result summaries
# ---------------------------------------------------------------------------


def _result_summary(
    *,
    mode: str,
    status: str,
    plan: V2FeederPlan,
    head: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    envelope = plan.envelope.as_dict()
    return {
        "schema": RESULT_SCHEMA,
        "mode": mode,
        "status": status,
        "chain_id": plan.chain_id,
        "signal_date": plan.inputs.signal_date,
        "spec_digest": plan.spec.spec_digest,
        "policy_id": plan.spec.policy.policy_id,
        "policy_status": plan.spec.status,
        "required_symbols": list(plan.inputs.required_symbols),
        "prior_regime_risk_on": plan.prior_regime_risk_on,
        "prev_record_sha256": plan.prev_record_sha256,
        "is_valid": True,
        "clock_started": False,
        "orders_placed": 0,
        "kelly_applied": False,
        "envelope_sha256": plan.envelope.envelope_sha256,
        "payload_sha256": plan.candidate.record_sha256,
        "envelope": envelope,
        "head": dict(head) if head is not None else None,
    }


def dry_run_v2_feeder(
    *,
    signal_date: str,
    chain_id: str = DEFAULT_CHAIN_ID,
    lane_dir: str | Path | None = None,
    policy_path: str | Path | None = None,
    spec: V2PolicySpec | None = None,
    payloads: Mapping[str, bytes] | None = None,
    fixtures_dir: str | Path | None = None,
    adapter: object | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    calendar_spec: Mapping[str, Any] | None = None,
    calendar_spec_dir: str | Path | Sequence[str | Path] | None = None,
    prior_regime_risk_on: bool | None = None,
    recorded_at_utc: str | None = None,
    code_digest: str | None = None,
) -> dict[str, Any]:
    """Compute a candidate and summary without writing a lane or archive."""
    if lane_dir is not None:
        _assert_valid_v2_lane_directory(Path(lane_dir))
    plan = build_v2_feeder_plan(
        signal_date=signal_date,
        lane_dir=lane_dir,
        chain_id=chain_id,
        policy_path=policy_path,
        spec=spec,
        payloads=payloads,
        fixtures_dir=fixtures_dir,
        adapter=adapter,
        lookback_days=lookback_days,
        calendar_spec=calendar_spec,
        calendar_spec_dir=calendar_spec_dir,
        prior_regime_risk_on=prior_regime_risk_on,
        recorded_at_utc=recorded_at_utc,
        code_digest=code_digest,
    )
    return _result_summary(mode="dry-run", status="dry_run", plan=plan)


def _has_anchor_marker(lane_dir: Path) -> bool:
    anchor_path = lane_dir / "anchor.json"
    proof_path = lane_dir / "records.jsonl.ots"
    return (
        anchor_path.is_symlink()
        or proof_path.is_symlink()
        or anchor_path.exists()
        or proof_path.exists()
    )


def _read_recovery_head(lane_dir: Path, resolved_chain: str) -> dict[str, Any] | None:
    head_path = lane_dir / "head.json"
    if not head_path.exists() and not head_path.is_symlink():
        return None
    if head_path.is_symlink() or not head_path.is_file():
        raise V2FeederError("lane head path is not a regular file")
    try:
        head = _load_json_object(head_path.read_bytes(), "lane head")
    except OSError as exc:
        raise V2FeederError("lane head is unreadable") from exc
    raw_count = head.get("count")
    if isinstance(raw_count, bool) or not isinstance(raw_count, int):
        raise V2FeederError("lane head does not match the records")
    head_chain = validate_chain_id(head.get("chain_id"))
    if head_chain != resolved_chain:
        raise V2FeederError(
            f"chain_id does not match existing lane: {resolved_chain!r} != {head_chain!r}"
        )
    return head


def _is_verified_pre_record_archive(
    archive_dir: Path,
    *,
    chain_id: str,
    prev_record_sha256: str,
    last_signal_date: str,
    expected_spec_digest: str,
) -> bool:
    """Return True when ``archive_dir`` matches an interrupted pre-record publish."""
    name = archive_dir.name
    if archive_dir.is_symlink() or not archive_dir.is_dir() or not _SIGNAL_DATE_RE.fullmatch(name):
        return False
    try:
        date.fromisoformat(name)
    except ValueError:
        return False
    if last_signal_date and name <= last_signal_date:
        return False
    manifest_path = archive_dir / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        return False
    try:
        manifest = _load_json_object(manifest_path.read_bytes(), "archive manifest")
    except (OSError, V2FeederError):
        return False
    if manifest.get("schema") != ARCHIVE_SCHEMA:
        return False
    if manifest.get("signal_date") != name or manifest.get("chain_id") != chain_id:
        return False
    if manifest.get("prev_record_sha256") != prev_record_sha256:
        return False
    if expected_spec_digest and manifest.get("spec_digest") != expected_spec_digest:
        return False
    raw_symbols = manifest.get("required_symbols")
    digests = manifest.get("payload_sha256")
    if (
        not isinstance(raw_symbols, list)
        or not raw_symbols
        or not isinstance(digests, Mapping)
    ):
        return False
    try:
        symbols = _validate_unique_symbols(raw_symbols)
    except V2FeederError:
        return False
    if set(digests.keys()) != set(symbols):
        return False
    allowed_entries = {"manifest.json"} | {f"{symbol}.json" for symbol in symbols}
    try:
        entries = list(archive_dir.iterdir())
    except OSError:
        return False
    if {entry.name for entry in entries} != allowed_entries:
        return False
    for entry in entries:
        if entry.is_symlink() or not entry.is_file():
            return False
    for symbol in symbols:
        expected_hash = digests.get(symbol)
        if not isinstance(expected_hash, str) or not _HEX64_RE.fullmatch(expected_hash):
            return False
        try:
            raw = _symbol_json_path(archive_dir, symbol).read_bytes()
        except OSError:
            return False
        if hashlib.sha256(raw).hexdigest() != expected_hash:
            return False
    return True


def _has_recoverable_interrupt_state(lane_dir: Path) -> bool:
    if not lane_dir.exists() or _has_anchor_marker(lane_dir):
        return False
    records_path = lane_dir / "records.jsonl"
    if records_path.is_symlink() or records_path.exists():
        return True
    archive_root = lane_dir / "archive"
    if archive_root.is_symlink() or not archive_root.is_dir():
        return False
    try:
        entries = list(archive_root.iterdir())
    except OSError:
        return False
    for entry in entries:
        if entry.is_symlink() or not entry.is_dir():
            continue
        if entry.name.startswith(".staging-"):
            return True
        manifest_path = entry / "manifest.json"
        if (
            _SIGNAL_DATE_RE.fullmatch(entry.name)
            and not manifest_path.is_symlink()
            and manifest_path.is_file()
        ):
            return True
    return False


def _recover_interrupted_append_locked(lane: V2ShadowLane, resolved_chain: str) -> None:
    """Repair interrupted unanchored head writes and pre-record archives under lock."""
    lane_dir = lane.root
    if _has_anchor_marker(lane_dir) or not _has_recoverable_interrupt_state(lane_dir):
        return
    records_path = lane_dir / "records.jsonl"
    if records_path.is_symlink() or (records_path.exists() and not records_path.is_file()):
        raise V2FeederError("lane records path is not a file")
    head = _read_recovery_head(lane_dir, resolved_chain)
    if records_path.exists():
        try:
            records, reconciled_head = lane._reconcile_locked(repair=True)
        except V2LaneError as exc:
            raise V2FeederError(f"lane_chain_invalid: {exc}") from exc
        recorded_dates = {str(item["envelope"]["signal_date"]) for item in records}
        expected_prev = str(reconciled_head["last_envelope_sha256"])
        expected_last_date = str(reconciled_head["last_signal_date"])
        expected_spec_digest = str(reconciled_head["spec_digest"])
        head_tmp = lane_dir / _RECOVERABLE_HEAD_TMP
        if head_tmp.exists() and not head_tmp.is_symlink() and head_tmp.is_file():
            head_tmp.unlink()
            _fsync_directory(lane_dir)
    else:
        if head is not None and (
            head.get("count") != 0
            or head.get("last_envelope_sha256") != GENESIS_PREV_RECORD_SHA256
        ):
            return
        recorded_dates = set()
        expected_prev = GENESIS_PREV_RECORD_SHA256
        expected_last_date = ""
        expected_spec_digest = ""

    archive_root = lane_dir / "archive"
    if archive_root.is_symlink() or not archive_root.is_dir():
        return
    try:
        if archive_root.resolve().parent != lane_dir.resolve():
            return
        entries = list(archive_root.iterdir())
    except OSError:
        return
    cleaned = False
    remaining: list[Path] = []
    for entry in entries:
        if entry.name.startswith(".staging-") and not entry.is_symlink() and entry.is_dir():
            shutil.rmtree(entry)
            cleaned = True
        elif entry.name not in recorded_dates:
            remaining.append(entry)
    if len(remaining) == 1 and _is_verified_pre_record_archive(
        remaining[0],
        chain_id=lane.chain_id,
        prev_record_sha256=expected_prev,
        last_signal_date=expected_last_date,
        expected_spec_digest=expected_spec_digest,
    ):
        shutil.rmtree(remaining[0])
        cleaned = True
    if cleaned:
        _fsync_directory(archive_root)
        try:
            has_remaining = any(archive_root.iterdir())
        except OSError:
            has_remaining = True
        if not recorded_dates and not has_remaining:
            _prune_empty_directory(archive_root)
            _fsync_directory(lane_dir)


def append_v2_lane_record(
    *,
    lane_dir: str | Path,
    signal_date: str,
    chain_id: str = DEFAULT_CHAIN_ID,
    policy_path: str | Path | None = None,
    spec: V2PolicySpec | None = None,
    payloads: Mapping[str, bytes] | None = None,
    fixtures_dir: str | Path | None = None,
    adapter: object | None = None,
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    calendar_spec: Mapping[str, Any] | None = None,
    calendar_spec_dir: str | Path | Sequence[str | Path] | None = None,
    prior_regime_risk_on: bool | None = None,
    recorded_at_utc: str | None = None,
    code_digest: str | None = None,
) -> dict[str, Any]:
    """Archive the raw payloads and append one verified V2 shadow record."""
    lane_path = Path(lane_dir)
    resolved_chain = validate_chain_id(chain_id)
    _assert_valid_v2_lane_directory(lane_path, allow_transient_head_tmp=True)
    resolved_spec = spec if spec is not None else _load_policy(policy_path)
    resolved_calendar = (
        dict(calendar_spec)
        if calendar_spec is not None
        else load_calendar_spec(calendar_spec_dir)
    )
    lane_has_state = (
        _lane_files_present(lane_path)
        or _has_recoverable_interrupt_state(lane_path)
    )
    if not lane_has_state:
        # Validate genesis inputs and reject unrecoverable directories strictly
        # read-only before creating lane_dir or its writer lock file.
        plan: V2FeederPlan | None = build_v2_feeder_plan(
            signal_date=signal_date,
            lane_dir=lane_dir,
            chain_id=resolved_chain,
            spec=resolved_spec,
            payloads=payloads,
            fixtures_dir=fixtures_dir,
            adapter=adapter,
            lookback_days=lookback_days,
            calendar_spec=resolved_calendar,
            prior_regime_risk_on=prior_regime_risk_on,
            recorded_at_utc=recorded_at_utc,
            code_digest=code_digest,
        )
        cached_payloads: Mapping[str, bytes] | None = plan.inputs.payloads
    else:
        plan = None
        cached_payloads = payloads

    initial_head = _read_recovery_head(lane_path, resolved_chain)
    lock_chain = str(initial_head["chain_id"]) if initial_head is not None else resolved_chain
    writer_lane = V2ShadowLane(lane_path, chain_id=lock_chain)
    with writer_lane._locked():
        # Hold the common writer lock continuously across interrupted-state
        # recovery, continuity verification, archive publication, and record
        # commitment so concurrent appends cannot race on pre-record archives.
        _assert_valid_v2_lane_directory(lane_path, allow_transient_head_tmp=True)
        _recover_interrupted_append_locked(writer_lane, resolved_chain)
        if plan is None or (
            _lane_files_present(lane_path)
            or _has_recoverable_interrupt_state(lane_path)
            or _has_anchor_marker(lane_path)
        ):
            plan = build_v2_feeder_plan(
                signal_date=signal_date,
                lane_dir=lane_dir,
                chain_id=resolved_chain,
                spec=resolved_spec,
                payloads=cached_payloads,
                fixtures_dir=fixtures_dir,
                adapter=adapter,
                lookback_days=lookback_days,
                calendar_spec=resolved_calendar,
                prior_regime_risk_on=prior_regime_risk_on,
                recorded_at_utc=recorded_at_utc,
                code_digest=code_digest,
            )
        lane_existed = lane_path.exists()
        archive_root = lane_path / "archive"
        archive_existed = archive_root.exists()
        lane = plan.state.lane or writer_lane
        staging, final_dir = _stage_archive(lane_path, plan)
        try:
            # Publish the immutable archive first. A failure here leaves the lane
            # untouched; the reverse order could commit a record whose archive was
            # never published and make replay permanently fail.
            _publish_archive(staging, final_dir)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            if not archive_existed:
                _prune_empty_directory(archive_root)
            if not lane_existed:
                _prune_empty_directory(lane_path)
            raise
        try:
            head = lane.append(plan.envelope.as_dict(), plan.candidate.as_dict())
        except BaseException:
            # If no durable record carries this signal date, roll the archive back
            # so a retry starts from a clean state. If the record write did become
            # durable, keep the archive: record and archive must stay paired.
            if not _lane_signal_marker_present(lane_path, plan.inputs.signal_date):
                shutil.rmtree(final_dir, ignore_errors=True)
                if not archive_existed:
                    _prune_empty_directory(archive_root)
                if not lane_existed:
                    _prune_empty_directory(lane_path)
            raise
        return _result_summary(mode="append", status="appended", plan=plan, head=head)


# ---------------------------------------------------------------------------
# Deterministic offline replay
# ---------------------------------------------------------------------------


def _load_json_object(raw: bytes, description: str) -> dict[str, Any]:
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise V2FeederError(f"{description} is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise V2FeederError(f"{description} must be a JSON object")
    return payload


def _verify_archive_payloads(
    archive_dir: Path,
    *,
    signal_date: str,
    spec: V2PolicySpec,
    chain_id: str,
) -> tuple[dict[str, bytes], dict[str, Any]]:
    manifest_path = archive_dir / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise V2FeederError(f"archive_manifest_missing:{signal_date}")
    try:
        manifest = _load_json_object(manifest_path.read_bytes(), "archive manifest")
    except OSError as exc:
        raise V2FeederError(f"archive_manifest_unreadable:{signal_date}") from exc
    if manifest.get("schema") != ARCHIVE_SCHEMA:
        raise V2FeederError(f"archive_manifest_schema_invalid:{signal_date}")
    if manifest.get("signal_date") != signal_date:
        raise V2FeederError(f"archive_manifest_signal_date_mismatch:{signal_date}")
    if manifest.get("spec_digest") != spec.spec_digest:
        raise V2FeederError(f"archive_manifest_spec_digest_mismatch:{signal_date}")
    if manifest.get("policy_id") != spec.policy.policy_id:
        raise V2FeederError(f"archive_manifest_policy_id_mismatch:{signal_date}")
    if manifest.get("policy_digest") != spec.policy.policy_digest():
        raise V2FeederError(f"archive_manifest_policy_digest_mismatch:{signal_date}")
    if manifest.get("chain_id") != chain_id:
        raise V2FeederError(f"archive_manifest_chain_id_mismatch:{signal_date}")
    symbols = derive_required_symbols(spec)
    if manifest.get("required_symbols") != list(symbols):
        raise V2FeederError(f"archive_manifest_symbols_mismatch:{signal_date}")
    digests = manifest.get("payload_sha256")
    if not isinstance(digests, Mapping) or set(digests) != set(symbols):
        raise V2FeederError(f"archive_manifest_digests_mismatch:{signal_date}")
    allowed_entries = {"manifest.json"} | {f"{symbol}.json" for symbol in symbols}
    try:
        entries = list(archive_dir.iterdir())
    except OSError as exc:
        raise V2FeederError(f"archive_unreadable:{signal_date}") from exc
    unexpected = sorted(
        entry.name
        for entry in entries
        if entry.is_symlink() or entry.name not in allowed_entries or not entry.is_file()
    )
    if unexpected:
        raise V2FeederError(
            f"archive_unexpected_entries:{signal_date}:{unexpected}"
        )
    payloads: dict[str, bytes] = {}
    for symbol in symbols:
        path = _symbol_json_path(archive_dir, symbol)
        if path.is_symlink() or not path.is_file():
            raise V2FeederError(f"archive_payload_missing:{signal_date}:{symbol}")
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise V2FeederError(f"archive_payload_unreadable:{signal_date}:{symbol}") from exc
        actual = hashlib.sha256(raw).hexdigest()
        if actual != digests.get(symbol):
            raise V2FeederError(f"archive_payload_digest_mismatch:{signal_date}:{symbol}")
        payloads[symbol] = raw
    return payloads, manifest


def _verify_normalized_inputs(
    manifest: Mapping[str, Any],
    inputs: V2FeederInputs,
    signal_date: str,
) -> None:
    normalized = manifest.get("normalized_inputs")
    if not isinstance(normalized, Mapping):
        raise V2FeederError(f"archive_normalized_inputs_missing:{signal_date}")
    if normalized.get("spy_daily_closes") != list(inputs.spy_daily_closes_text):
        raise V2FeederError(f"archive_spy_closes_mismatch:{signal_date}")
    if normalized.get("spy_sessions") != list(inputs.spy_sessions):
        raise V2FeederError(f"archive_spy_sessions_mismatch:{signal_date}")
    if normalized.get("month_end_sessions") != list(inputs.month_end_sessions):
        raise V2FeederError(f"archive_month_end_sessions_mismatch:{signal_date}")
    monthly = normalized.get("monthly_total_returns")
    if not isinstance(monthly, Mapping) or set(monthly) != set(inputs.required_symbols):
        raise V2FeederError(f"archive_monthly_returns_mismatch:{signal_date}")
    for symbol in inputs.required_symbols:
        if monthly.get(symbol) != list(inputs.monthly_total_returns_text[symbol]):
            raise V2FeederError(
                f"archive_monthly_returns_mismatch:{signal_date}:{symbol}"
            )


def replay_v2_lane(
    lane_dir: str | Path,
    *,
    policy_path: str | Path | None = None,
    spec: V2PolicySpec | None = None,
    calendar_spec: Mapping[str, Any] | None = None,
    calendar_spec_dir: str | Path | Sequence[str | Path] | None = None,
    chain_id: str | None = None,
) -> dict[str, Any]:
    """Verify the lane chain, archives, and candidate bit-for-bit parity offline."""
    root = Path(lane_dir)
    _assert_valid_v2_lane_directory(root)
    if not root.is_dir():
        raise V2FeederError("lane_dir does not exist")
    if not _lane_files_present(root):
        raise V2FeederError("lane_dir is not an initialized V2 lane")
    records, head = _read_verified_records_readonly(root)
    lane_chain_id = str(head["chain_id"])
    if chain_id is not None:
        validate_chain_id(chain_id)
        if lane_chain_id != chain_id:
            raise V2FeederError(
                f"chain_id does not match existing lane: {chain_id!r} != {lane_chain_id!r}"
            )
    validate_chain_id(lane_chain_id)
    policy = spec if spec is not None else _load_policy(policy_path)
    calendar = (
        dict(calendar_spec)
        if calendar_spec is not None
        else load_calendar_spec(calendar_spec_dir)
    )
    signal_dates = [str(record["envelope"]["signal_date"]) for record in records]
    archive_root = root / "archive"
    strategy_prior: bool | None = None
    previous_sha = GENESIS_PREV_RECORD_SHA256
    for index, record in enumerate(records):
        envelope = record["envelope"]
        payload = record["payload"]
        signal_date = str(envelope["signal_date"])
        archive_dir = archive_root / signal_date
        payloads, manifest = _verify_archive_payloads(
            archive_dir,
            signal_date=signal_date,
            spec=policy,
            chain_id=lane_chain_id,
        )
        inputs = build_v2_feeder_inputs(
            signal_date=signal_date,
            spec=policy,
            payloads=payloads,
            calendar_spec=calendar,
        )
        _verify_normalized_inputs(manifest, inputs, signal_date)
        manifest_prior = manifest.get("prior_regime_risk_on")
        if not isinstance(manifest_prior, bool):
            raise V2FeederError(f"archive_prior_regime_missing:{signal_date}")
        expected_prior = strategy_prior if index > 0 else manifest_prior
        if index > 0 and manifest_prior is not expected_prior:
            raise V2FeederError(f"archive_prior_regime_mismatch:{signal_date}")
        if manifest.get("prev_record_sha256") != previous_sha:
            raise V2FeederError(f"archive_prev_record_mismatch:{signal_date}")
        recorded_at_utc = payload.get("recorded_at_utc")
        code_digest = payload.get("code_digest")
        if manifest.get("recorded_at_utc") != recorded_at_utc:
            raise V2FeederError(f"archive_recorded_at_mismatch:{signal_date}")
        if manifest.get("code_digest") != code_digest:
            raise V2FeederError(f"archive_code_digest_mismatch:{signal_date}")
        rebuilt = build_v2_shadow_candidate(
            spec=policy,
            signal_date=signal_date,
            monthly_total_returns=inputs.monthly_total_returns,
            spy_daily_closes=inputs.spy_daily_closes,
            prior_regime_risk_on=expected_prior,
            prev_record_sha256=previous_sha,
            code_digest=code_digest,
            recorded_at_utc=recorded_at_utc,
            chain_id=lane_chain_id,
        )
        _assert_shadow_invariants(rebuilt)
        if rebuilt.record.get("is_valid") is not True:
            raise V2FeederError(f"replay_candidate_invalid:{signal_date}")
        if rebuilt.record_sha256 != payload.get("record_sha256"):
            raise V2FeederError(f"replay_payload_sha256_mismatch:{signal_date}")
        if rebuilt.as_dict() != dict(payload):
            raise V2FeederError(f"replay_payload_mismatch:{signal_date}")
        rebuilt_envelope = rebuilt.to_ledger_envelope()
        if rebuilt_envelope.envelope_sha256 != envelope.get("envelope_sha256"):
            raise V2FeederError(f"replay_envelope_sha256_mismatch:{signal_date}")
        if rebuilt_envelope.as_dict() != dict(envelope):
            raise V2FeederError(f"replay_envelope_mismatch:{signal_date}")
        strategy_prior = _next_strategy_prior(
            expected_prior,
            signal_date=signal_date,
            risk_on=bool(rebuilt_envelope.envelope["regime"]["risk_on"]),
            calendar_spec=calendar,
        )
        previous_sha = rebuilt_envelope.envelope_sha256

    return {
        "schema": REPLAY_SCHEMA,
        "chain_id": lane_chain_id,
        "records": len(records),
        "signal_dates": signal_dates,
        "bit_for_bit_match": True,
        "head": dict(head),
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_bool(value: str) -> bool:
    normalized = value.strip().lower()
    if normalized in ("true", "1", "yes", "on"):
        return True
    if normalized in ("false", "0", "no", "off"):
        return False
    raise argparse.ArgumentTypeError("expected true or false")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m shadow.v2_feeder",
        description="Read-only V2 market-data feeder for the shadow.v2_lane drill chain",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_common(subparser: argparse.ArgumentParser, *, lane_required: bool) -> None:
        subparser.add_argument("--signal-date", required=True)
        subparser.add_argument("--policy", default=None)
        subparser.add_argument(
            "--calendar-spec-dir",
            action="append",
            default=None,
            metavar="DIR",
            help=(
                "C-SA-22 bundle or parent directory; repeat to compose "
                "multiple yearly bundles (default: every contiguous bundle)"
            ),
        )
        subparser.add_argument("--chain-id", default=DEFAULT_CHAIN_ID)
        subparser.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
        subparser.add_argument(
            "--prior-regime-risk-on",
            "--prior-risk-on",
            dest="prior_regime_risk_on",
            type=_parse_bool,
            nargs="?",
            const=True,
            default=None,
        )
        subparser.add_argument("--recorded-at-utc", default=None)
        subparser.add_argument("--code-digest", default=None)
        subparser.add_argument("--lane-dir", required=lane_required, default=None)

    dry_run = subparsers.add_parser("dry-run", help="compute without writing")
    add_common(dry_run, lane_required=False)
    dry_run.add_argument("--fixtures-dir", default=None)

    append = subparsers.add_parser("append", help="archive and append one record")
    add_common(append, lane_required=True)
    append.add_argument("--fixtures-dir", default=None)

    replay = subparsers.add_parser("replay", help="verify lane and archives offline")
    replay.add_argument("--lane-dir", required=True)
    replay.add_argument("--policy", default=None)
    replay.add_argument(
        "--calendar-spec-dir",
        action="append",
        default=None,
        metavar="DIR",
        help=(
            "C-SA-22 bundle or parent directory; repeat to compose "
            "multiple yearly bundles (default: every contiguous bundle)"
        ),
    )
    replay.add_argument("--chain-id", default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "replay":
            result = replay_v2_lane(
                args.lane_dir,
                policy_path=args.policy,
                calendar_spec_dir=args.calendar_spec_dir,
                chain_id=args.chain_id,
            )
        elif args.command == "dry-run":
            result = dry_run_v2_feeder(
                signal_date=args.signal_date,
                chain_id=args.chain_id,
                lane_dir=args.lane_dir,
                policy_path=args.policy,
                fixtures_dir=args.fixtures_dir,
                lookback_days=args.lookback_days,
                calendar_spec_dir=args.calendar_spec_dir,
                prior_regime_risk_on=args.prior_regime_risk_on,
                recorded_at_utc=args.recorded_at_utc,
                code_digest=args.code_digest,
            )
        else:
            result = append_v2_lane_record(
                lane_dir=args.lane_dir,
                signal_date=args.signal_date,
                chain_id=args.chain_id,
                policy_path=args.policy,
                fixtures_dir=args.fixtures_dir,
                lookback_days=args.lookback_days,
                calendar_spec_dir=args.calendar_spec_dir,
                prior_regime_risk_on=args.prior_regime_risk_on,
                recorded_at_utc=args.recorded_at_utc,
                code_digest=args.code_digest,
            )
    except (V2FeederError, ValueError, CalendarDigestError, V2LaneError, OSError) as exc:
        print(
            json.dumps(
                {
                    "schema": "qsl.v2_feeder_error.v1",
                    "status": "rejected",
                    "error": str(exc),
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1
    print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = (
    "ARCHIVE_SCHEMA",
    "DEFAULT_CHAIN_ID",
    "DEFAULT_LOOKBACK_DAYS",
    "MAX_LOOKBACK_DAYS",
    "MIN_LOOKBACK_DAYS",
    "REPLAY_SCHEMA",
    "RESULT_SCHEMA",
    "V2FeederError",
    "V2FeederInputs",
    "V2FeederPlan",
    "append_v2_lane_record",
    "build_v2_feeder_inputs",
    "build_v2_feeder_plan",
    "compose_calendar_specs",
    "derive_required_symbols",
    "dry_run_v2_feeder",
    "load_calendar_spec",
    "load_payloads",
    "main",
    "replay_v2_lane",
    "resolve_calendar_session",
    "validate_chain_id",
    "validate_lookback_days",
)
