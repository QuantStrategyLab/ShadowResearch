"""One forward-only XNYS observation. Immutable daily objects, separate trusted heads."""

from datetime import date, datetime, time, timedelta, timezone
import hashlib
from http.client import HTTPConnection, HTTPSConnection
from io import BytesIO
import json
import os
import re
from pathlib import Path
import tempfile
from urllib.parse import quote
from zipfile import ZIP_DEFLATED, ZipFile
from zoneinfo import ZoneInfo

import quant_platform_kit
from quant_platform_kit.risk.v2_policy import load_v2_policy

import shadow
from shadow.calendar_consumer import resolve_session
from shadow.ots import OpenTimestampsClient, verify_ots_bytes
from shadow.v2_feeder import (
    append_v2_lane_record, derive_required_symbols, load_calendar_spec, load_payloads, replay_v2_lane,
)
from shadow.v2_lane import GENESIS_PREV

_CONFIG_PATH = Path(__file__).resolve().parents[2] / "config/v2-s4-scheduler.json"
_CONFIG = json.loads(_CONFIG_PATH.read_text())
_ET = ZoneInfo(_CONFIG["timezone"])


def code_manifest_digest():
    """Bind installed package contents and the S4 schedule, independent of install paths."""
    targets = [("config/" + _CONFIG_PATH.name, _CONFIG_PATH)]
    for package in (shadow, quant_platform_kit):
        root = Path(package.__file__).resolve().parent
        for path in sorted(root.rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts:
                targets.append((path.relative_to(root.parent).as_posix(), path))
    digest = hashlib.sha256()
    for name, path in targets:
        content = path.read_bytes()
        digest.update(name.encode() + b"\x00")
        digest.update(len(content).to_bytes(8, "big"))
        digest.update(content)
    return digest.hexdigest()


class Objects:
    """GCS JSON API using the job identity. No overwrite, list or delete operations."""

    def __init__(self):
        metadata = HTTPConnection("metadata.google.internal", timeout=5)
        metadata.request("GET", "/computeMetadata/v1/instance/service-accounts/default/token",
                         headers={"Metadata-Flavor": "Google"})
        response = metadata.getresponse()
        if response.status != 200:
            raise RuntimeError("identity unavailable")
        self._headers = {"Authorization": "Bearer " + json.load(response)["access_token"]}
        self._storage = HTTPSConnection("storage.googleapis.com", timeout=30)

    def read(self, bucket, name):
        path = f"/storage/v1/b/{bucket}/o/{quote(name, safe='')}?alt=media"
        self._storage.request("GET", path, headers=self._headers)
        response = self._storage.getresponse()
        body = response.read()
        if response.status == 404:
            return None
        if response.status != 200:
            raise RuntimeError("object read failed")
        return body

    def create(self, bucket, name, body):
        path = f"/upload/storage/v1/b/{bucket}/o?uploadType=media&ifGenerationMatch=0&name={quote(name, safe='')}"
        self._storage.request("POST", path, body, {**self._headers, "Content-Type": "application/octet-stream"})
        response = self._storage.getresponse()
        response.read()
        if response.status != 200:
            raise RuntimeError("create-only publication failed")


def _sessions(start, today, calendar):
    days = []
    day = date.fromisoformat(start)
    while day <= today:
        session = resolve_session("XNYS", day.isoformat(), spec=calendar)
        if session["session_state"] == "unknown":
            raise ValueError("calendar coverage")
        if session["is_trading_day"]:
            days.append(day.isoformat())
        day += timedelta(days=1)
    if not days or days[0] != start:
        raise ValueError("invalid genesis session")
    return days


def _miss(store, heads, day, identity, reason):
    failure = {"status": "failed", "session_date": day, "stage": "deadline", "reason": reason}
    store.create(heads, f"{day}.json", json.dumps({**failure, "identity": identity}).encode())
    print(json.dumps({**failure, "severity": "ERROR"}), flush=True)


def _restore(store, data, heads, root, days, identity):
    """Reconstruct only committed sessions. Never trust a data-bucket head alone."""
    digest = hashlib.sha256()
    observed = []
    for day in days:
        if len(observed) == _CONFIG["sessions"]:
            break
        committed = store.read(heads, f"{day}.json")
        if committed is None:
            # Reserve the missed date permanently, even if a ZIP was staged without a head.
            _miss(store, heads, day, identity, "missing_commit")
            continue
        receipt = json.loads(committed)
        if receipt["identity"] != identity:
            raise ValueError("identity mismatch")
        if receipt.get("status") == "failed":
            if receipt.get("session_date") != day or "head" in receipt:
                raise ValueError("invalid failure record")
            continue
        raw = store.read(data, f"{day}.zip")
        if not raw or hashlib.sha256(raw).hexdigest() != receipt["archive_sha256"]:
            raise ValueError("observation mismatch")
        observed.append(day)
        with ZipFile(BytesIO(raw)) as archive:
            row = archive.read("record.json")
            record = json.loads(row)
            if record["payload"]["code_digest"] != identity["code"]:
                raise ValueError("identity mismatch")
            envelope = record["envelope"]
            expected = {
                "count": len(observed), "chain_id": "shadow-v2-" + days[0], "last_signal_date": day,
                "last_envelope_sha256": envelope["envelope_sha256"], "spec_digest": identity["policy"],
            }
            if receipt["head"] != expected:
                raise ValueError("trusted head mismatch")
            digest.update(row)
            if not verify_ots_bytes(archive.read("records.jsonl.ots"), digest.hexdigest())[0]:
                raise ValueError("invalid timestamp")
            with (root / "records.jsonl").open("ab") as records:
                records.write(row)
            target = root / "archive" / day
            target.mkdir(parents=True)
            for name in archive.namelist():
                if name.startswith("archive/") and Path(name).parent == Path("archive"):
                    (target / Path(name).name).write_bytes(archive.read(name))
        (root / "head.json").write_text(json.dumps(receipt["head"]))
    return observed


def _pack(root, day, ots):
    records = (root / "records.jsonl").read_bytes()
    proof, _ = ots.stamp_digest(hashlib.sha256(records).hexdigest())
    buffer = BytesIO()
    with ZipFile(buffer, "w", ZIP_DEFLATED) as archive:
        archive.writestr("record.json", records.splitlines(keepends=True)[-1])
        archive.writestr("records.jsonl.ots", proof)
        for path in (root / "archive" / day).iterdir():
            archive.write(path, "archive/" + path.name)
    return buffer.getvalue()


def _observe(store, data, heads, root, days, calendar, spec, identity, deadline, now, context):
    day = days[-1]
    chain = "shadow-v2-" + days[0]
    context["stage"] = "restore"
    committed = store.read(heads, f"{day}.json") is not None
    observed = _restore(store, data, heads, root, days if committed else days[:-1], identity)
    if committed:
        if day not in observed:
            raise TimeoutError("failed session")
        replay_v2_lane(root, chain_id=chain, calendar_spec=calendar, spec=spec)
        return "already_observed"
    if len(observed) == _CONFIG["sessions"]:
        return "window_ended"

    def check_deadline():
        moment = now()
        if moment >= deadline:
            _miss(store, heads, day, identity, "deadline_exceeded")
            raise TimeoutError("decision deadline")
        return moment

    check_deadline()
    context["stage"] = "fetch"
    payloads = load_payloads(symbols=derive_required_symbols(spec), signal_date=day)
    fetched = check_deadline().astimezone(timezone.utc).isoformat()
    context["stage"] = "append"
    result = append_v2_lane_record(
        lane_dir=root, signal_date=day, chain_id=chain, calendar_spec=calendar, spec=spec,
        prior_regime_risk_on=identity["genesis"]["prior_regime_risk_on"] if not observed else None,
        recorded_at_utc=fetched, payloads=payloads, code_digest=identity["code"],
    )
    manifest_path = root / "archive" / day / "manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    manifest.update(source="Tiingo", retrieval_time_utc=fetched)
    manifest_path.write_text(json.dumps(manifest, sort_keys=True))
    context["stage"] = "replay"
    replay = replay_v2_lane(root, chain_id=chain, calendar_spec=calendar, spec=spec)
    if replay["signal_dates"] != [*observed, day] or replay["head"] != result["head"] or not replay["bit_for_bit_match"]:
        raise ValueError("incomplete replay")
    context["stage"] = "timestamp"
    raw = _pack(root, day, OpenTimestampsClient())
    check_deadline()
    context["stage"] = "archive"
    store.create(data, f"{day}.zip", raw)
    check_deadline()
    context["stage"] = "publish"
    receipt = {"head": result["head"], "identity": identity, "archive_sha256": hashlib.sha256(raw).hexdigest()}
    store.create(heads, f"{day}.json", json.dumps(receipt).encode())
    return "observed"


def _run(moment, now, context):
    day = context["session_date"]
    calendar = load_calendar_spec()
    session = resolve_session("XNYS", day, spec=calendar)
    if session["session_state"] == "closed":
        return "closed"
    if session["session_state"] not in ("regular", "half_day") or session["blocks_eligibility"]:
        raise ValueError("unresolved session")
    start, end = _CONFIG[session["session_state"]]
    if moment.time() < time.fromisoformat(start):
        return "not_due"
    deadline = datetime.combine(moment.date(), time.fromisoformat(end), _ET)
    context["stage"] = "genesis"
    data, heads = os.environ["V2_DATA_BUCKET"], os.environ["V2_HEAD_BUCKET"]
    if not data or not heads or data == heads:
        raise ValueError("separate buckets required")
    store = Objects()
    genesis = json.loads(store.read(heads, "genesis.json"))
    if genesis["previous"] != GENESIS_PREV or type(genesis["prior_regime_risk_on"]) is not bool:
        raise ValueError("invalid genesis")
    if date.fromisoformat(genesis["start"]) > moment.date():
        return "not_due"
    days = _sessions(genesis["start"], moment.date(), calendar)
    context["stage"] = "identity"
    spec = load_v2_policy()
    spec.require_frozen()
    identity = {"image": os.environ["V2_IMAGE_DIGEST"], "code": code_manifest_digest(),
                "calendar": calendar["spec_digest"], "policy": spec.spec_digest}
    if not re.fullmatch("[0-9a-f]{64}", identity["image"]) or genesis.get("identity") != identity:
        raise ValueError("identity mismatch")
    identity["genesis"] = genesis
    with tempfile.TemporaryDirectory() as tmp:
        return _observe(store, data, heads, Path(tmp), days, calendar, spec, identity, deadline, now, context)


def run(*, now=lambda: datetime.now(timezone.utc)):
    moment = now().astimezone(_ET)
    context = {"session_date": moment.date().isoformat(), "stage": "calendar"}
    try:
        return _run(moment, now, context)
    except Exception as exc:
        # Never include provider exception text, URLs or object names.
        reason = {
            "identity mismatch": "identity_mismatch", "observation mismatch": "archive_mismatch",
            "trusted head mismatch": "head_mismatch", "invalid timestamp": "invalid_timestamp",
            "decision deadline": "deadline_exceeded", "failed session": "session_failed",
        }.get(str(exc), context["stage"] + "_failed")
        print(json.dumps({**context, "severity": "ERROR", "status": "failed", "reason": reason}), flush=True)
        raise


if __name__ == "__main__":
    try:
        print(json.dumps({"status": run(), "orders_placed": 0, "kelly_applied": False}))
    except Exception:
        raise SystemExit(1) from None
