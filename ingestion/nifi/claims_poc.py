"""Claims ingestion in Apache NiFi, and its comparison with the Python extractor (spec §5.4).

    python -m ingestion.nifi.claims_poc deploy
    python -m ingestion.nifi.claims_poc run --window-start 2026-12-01T00:00:00Z --window-end 2026-12-16T00:00:00Z
    python -m ingestion.nifi.claims_poc compare --window-start ... --window-end ...

The flow, created through NiFi's REST API so that it is reviewed and versioned as code::

    GetMongo ─► CryptographicHashContent ─► PutS3Object
                                              └─ failure, after retries ─► a queue an operator can see

It reads MongoDB directly and writes JSON to ``s3://<bronze>/bronze_poc/nifi/claims/``. Nothing in
the platform reads that prefix, and no watermark or ``batch_runs`` row is touched. The Python side
of the comparison writes its Parquet under ``bronze_poc/python/``, through the production
``BatchWriter``, for the same reason.

GetMongo keeps no watermark, so the caller passes the window. The run's prefix is the platform's
``batch_id`` for that window and a file's name is its content hash, so a rerun of a window writes
the same objects again instead of adding new ones.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx
from bson import json_util

from ingestion import contracts
from ingestion.bronze import RAW_DOCUMENT_COLUMN, BatchWriter
from ingestion.extract import batch_id
from ingestion.objectstore import S3ObjectStore
from ingestion.sources import ClaimsApiSource, MongoSource, Window, _require, load_env

CONTRACT = "claims.claims"
GROUP = "claims-bronze-poc"
NIFI_PREFIX = "bronze_poc/nifi/claims/"
PYTHON_PREFIX = "bronze_poc/python/"
DOCUMENTS_PER_FILE = 500  # the page size of the Claims API, so the sides write similar chunks
MONGO, HASH, S3 = "read claims window", "hash content", "write to bronze_poc"


# The service's own user and password properties always authenticate against `admin`, but the
# read-only user belongs to claims_db. NiFi fills in the password from the container's environment.
MONGO_URI = (
    "mongodb://claims_extract:${CLAIMS_DB_EXTRACT_PASSWORD:urlEncode()}@claims-db:27017/"
    "?authSource=claims_db&directConnection=true"
)


class NifiError(RuntimeError):
    """NiFi refused a request, or the flow did not finish."""


def run_prefix(window: Window) -> str:
    contract = contracts.load(CONTRACT)
    return f"{NIFI_PREFIX}batch_id={batch_id(contract.source_system, contract.source_entity, window)}/"


def mongo_query() -> str:
    """The extractor's window filter. ``#{...}`` are NiFi parameters, set for each run."""
    bounds = {"$gte": {"$date": "#{window.start}"}, "$lt": {"$date": "#{window.end}"}}
    return json.dumps({"updated_at": bounds})


def instant(value: datetime) -> str:
    """Extended JSON date. BSON dates hold milliseconds, so a finer bound would be cut off."""
    if value.microsecond % 1000:
        raise ValueError(f"{value.isoformat()}: the window bounds must be whole milliseconds")
    return value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def documents(data: bytes) -> list[dict[str, Any]]:
    """The documents of one NiFi file: a JSON array, or a single object."""
    parsed = json_util.loads(data.decode("utf-8"))
    return parsed if isinstance(parsed, list) else [parsed]


def difference(expected: Iterable[dict[str, Any]], actual: Iterable[dict[str, Any]]) -> dict[str, int]:
    """Compares documents by ``_id`` and full content, whatever their order or JSON spelling."""
    left, right = list(expected), list(actual)
    a = {str(d["_id"]): d for d in left}
    b = {str(d["_id"]): d for d in right}
    return {
        "expected": len(left),
        "actual": len(right),
        "missing": len(a.keys() - b.keys()),
        "unexpected": len(b.keys() - a.keys()),
        "duplicates": len(right) - len(b),
        "different": sum(a[key] != b[key] for key in a.keys() & b.keys()),
    }


@dataclass
class Nifi:
    """The few REST calls this proof of concept needs."""

    http: httpx.Client
    sleep: Callable[[float], None] = field(default=time.sleep)

    @classmethod
    def from_env(cls) -> Nifi:
        load_env()
        # verify=False: NiFi creates a self-signed certificate, and the port is bound to 127.0.0.1.
        http = httpx.Client(
            base_url=f"https://localhost:{os.environ.get('NIFI_HOST_PORT') or 8443}/nifi-api", verify=False, timeout=60
        )
        form = {"username": "admin", "password": _require("NIFI_PASSWORD")}
        answer = http.post("/access/token", data=form)
        if answer.status_code != 201:
            raise NifiError(f"login failed: {answer.status_code} {answer.text[:200]}")
        http.headers["Authorization"] = f"Bearer {answer.text}"
        return cls(http)

    def call(self, method: str, path: str, body: dict[str, Any] | None = None, **params: Any) -> dict[str, Any]:
        answer = self.http.request(method, path, json=body, params=params)
        if answer.status_code >= 400:
            raise NifiError(f"{method} {path}: {answer.status_code} {answer.text[:500]}")
        return answer.json() if answer.content else {}

    def wait(self, what: str, done: Callable[[], Any], timeout: float = 120) -> Any:
        deadline = time.monotonic() + timeout
        while not (result := done()):
            if time.monotonic() > deadline:
                raise NifiError(f"timed out after {timeout:.0f} s waiting for {what}")
            self.sleep(0.2)
        return result

    def group(self) -> dict[str, Any] | None:
        flow = self.call("GET", "/flow/process-groups/root")["processGroupFlow"]["flow"]
        return next((g for g in flow["processGroups"] if g["component"]["name"] == GROUP), None)

    def flow(self, group_id: str) -> dict[str, Any]:
        return self.call("GET", f"/flow/process-groups/{group_id}")["processGroupFlow"]["flow"]

    def processor(self, group_id: str, name: str) -> dict[str, Any]:
        return next(p for p in self.flow(group_id)["processors"] if p["component"]["name"] == name)

    def set_state(self, kind: str, entity_id: str, state: str) -> None:
        revision = self.call("GET", f"/{kind}/{entity_id}")["revision"]
        self.call("PUT", f"/{kind}/{entity_id}/run-status", {"revision": revision, "state": state})

    def delete(self, kind: str, entity_id: str) -> None:
        revision = self.call("GET", f"/{kind}/{entity_id}")["revision"]
        self.call("DELETE", f"/{kind}/{entity_id}", version=revision["version"])


def named_properties(descriptors: dict[str, Any], values: dict[str, str]) -> dict[str, str]:
    """Maps the property names a person sees in NiFi to the names its API uses."""
    names = {d["displayName"]: name for name, d in descriptors.items()}
    names.update({name: name for name in descriptors})
    if unknown := sorted(values.keys() - names.keys()):
        raise NifiError(f"no such property: {', '.join(unknown)}; there are: {', '.join(sorted(names))}")
    return {names[key]: value for key, value in values.items()}


def deploy(nifi: Nifi) -> str:
    """Creates the flow, replacing an earlier version of it; returns the process group id."""
    remove(nifi)
    parameters = {"window.start": "1970-01-01T00:00:00.000Z", "window.end": "1970-01-01T00:00:00.000Z", "prefix": "x/"}
    context = nifi.call(
        "POST",
        "/parameter-contexts",
        {
            "revision": {"version": 0},
            "component": {
                "name": GROUP,
                "parameters": [
                    {"parameter": {"name": k, "value": v, "sensitive": False}} for k, v in parameters.items()
                ],
            },
        },
    )
    group_id = nifi.call(
        "POST",
        "/process-groups/root/process-groups",
        {
            "revision": {"version": 0},
            "component": {
                "name": GROUP,
                "position": {"x": 0, "y": 0},
                "parameterContext": {"id": context["id"]},
                "comments": "Spec §5.4. Deployed by ingestion/nifi/claims_poc.py; change it there.",
            },
        },
    )["id"]

    mongo = _service(
        nifi,
        group_id,
        "MongoDBControllerService",
        {"Mongo URI": MONGO_URI},
    )
    credentials = _service(
        nifi,
        group_id,
        "AWSCredentialsProviderControllerService",
        {
            "Access Key ID": _require("S3_ACCESS_KEY_INGESTION"),
            "Secret Access Key": _require("S3_SECRET_KEY_INGESTION"),
        },
    )
    read = _processor(
        nifi,
        group_id,
        MONGO,
        "GetMongo",
        {
            "Client Service": mongo,
            "Mongo Database Name": "claims_db",
            "Mongo Collection Name": "claims",
            "JSON Type": "Extended",
            "Query": mongo_query(),
            "Sort": json.dumps({"updated_at": 1, "_id": 1}),
            "Results Per FlowFile": str(DOCUMENTS_PER_FILE),
            "Batch Size": str(DOCUMENTS_PER_FILE),
        },
        ends=["failure", "original"],
    )
    digest = _processor(
        nifi, group_id, HASH, "CryptographicHashContent", {"Hash Algorithm": "SHA-256"}, ends=["failure"]
    )
    write = _processor(
        nifi,
        group_id,
        S3,
        "PutS3Object",
        {
            "Bucket": _require("BUCKET_BRONZE"),
            "Object Key": "#{prefix}${content_SHA-256}.json",
            "Region": os.environ.get("S3_REGION") or "us-east-1",
            "Endpoint Override URL": _require("S3_ENDPOINT"),
            "Use Path Style Access": "true",
            "AWS Credentials Provider Service": credentials,
        },
        ends=["success"],
        retry=["failure"],
    )
    failed = nifi.call(
        "POST",
        f"/process-groups/{group_id}/funnels",
        {"revision": {"version": 0}, "component": {"position": {"x": 600, "y": 400}}},
    )["id"]
    _connect(nifi, group_id, read, digest, "success")
    _connect(nifi, group_id, digest, write, "success")
    _connect(nifi, group_id, write, failed, "failure", target="FUNNEL")
    for name in (HASH, S3):
        nifi.set_state("processors", nifi.processor(group_id, name)["id"], "RUNNING")
    return group_id


def remove(nifi: Nifi) -> None:
    """Deletes the flow, what it left in its queues, its services and its parameters."""
    if group := nifi.group():
        group_id = group["id"]
        nifi.call("PUT", f"/flow/process-groups/{group_id}", {"id": group_id, "state": "STOPPED"})
        nifi.wait("the processors to stop", lambda: not _active(nifi, group_id))
        request = nifi.call("POST", f"/process-groups/{group_id}/empty-all-connections-requests")["dropRequest"]
        path = f"/process-groups/{group_id}/empty-all-connections-requests/{request['id']}"
        nifi.wait("the queues to empty", lambda: nifi.call("GET", path)["dropRequest"]["finished"])
        nifi.call("DELETE", path)
        services = f"/flow/process-groups/{group_id}/controller-services"
        nifi.call("PUT", services, {"id": group_id, "state": "DISABLED"})
        nifi.wait(
            "the services to stop",
            lambda: all(
                s["component"]["state"] == "DISABLED" for s in nifi.call("GET", services)["controllerServices"]
            ),
        )
        nifi.delete("process-groups", group_id)
    for context in nifi.call("GET", "/flow/parameter-contexts")["parameterContexts"]:
        if context["component"]["name"] == GROUP:
            nifi.delete("parameter-contexts", context["id"])


def _type(nifi: Nifi, kind: str, name: str) -> dict[str, Any]:
    listing = nifi.call("GET", f"/flow/{kind}-types")
    found = next(iter(listing.values()))
    return next(t for t in found if t["type"].endswith(f".{name}"))


def _service(nifi: Nifi, group_id: str, name: str, values: dict[str, str]) -> str:
    kind = _type(nifi, "controller-service", name)
    created = nifi.call(
        "POST",
        f"/process-groups/{group_id}/controller-services",
        {"revision": {"version": 0}, "component": {"type": kind["type"], "bundle": kind["bundle"], "name": name}},
    )
    properties = named_properties(created["component"]["descriptors"], values)
    nifi.call(
        "PUT",
        f"/controller-services/{created['id']}",
        {"revision": created["revision"], "component": {"id": created["id"], "properties": properties}},
    )

    def validated() -> bool:
        component = nifi.call("GET", f"/controller-services/{created['id']}")["component"]
        if component["validationStatus"] == "INVALID":
            raise NifiError(f"{name} is not valid: {component['validationErrors']}")
        return component["validationStatus"] == "VALID"

    nifi.wait(f"{name} to be validated", validated)
    nifi.set_state("controller-services", created["id"], "ENABLED")
    path = f"/controller-services/{created['id']}"
    nifi.wait(f"{name} to be enabled", lambda: nifi.call("GET", path)["component"]["state"] == "ENABLED")
    return created["id"]


def _processor(
    nifi: Nifi,
    group_id: str,
    title: str,
    name: str,
    values: dict[str, str],
    *,
    ends: list[str],
    retry: list[str] | None = None,
) -> str:
    kind = _type(nifi, "processor", name)
    column = len(nifi.flow(group_id)["processors"])
    created = nifi.call(
        "POST",
        f"/process-groups/{group_id}/processors",
        {
            "revision": {"version": 0},
            "component": {
                "type": kind["type"],
                "bundle": kind["bundle"],
                "name": title,
                "position": {"x": 0, "y": 200 * column},
            },
        },
    )
    config: dict[str, Any] = {
        "properties": named_properties(created["component"]["config"]["descriptors"], values),
        "autoTerminatedRelationships": ends,
    }
    if retry:
        # Like the extractor: several attempts with growing pauses, then a visible failure.
        config |= {"retriedRelationships": retry, "retryCount": 4, "maxBackoffPeriod": "30 secs"}
        config["backoffMechanism"] = "PENALIZE_FLOWFILE"
        config["penaltyDuration"] = "2 sec"
    nifi.call(
        "PUT",
        f"/processors/{created['id']}",
        {"revision": created["revision"], "component": {"id": created["id"], "config": config}},
    )
    return created["id"]


def _connect(nifi: Nifi, group_id: str, source: str, to: str, relationship: str, target: str = "PROCESSOR") -> None:
    component = {
        "source": {"id": source, "groupId": group_id, "type": "PROCESSOR"},
        "destination": {"id": to, "groupId": group_id, "type": target},
        "selectedRelationships": [relationship],
    }
    nifi.call("POST", f"/process-groups/{group_id}/connections", {"revision": {"version": 0}, "component": component})


def _set_parameters(nifi: Nifi, values: dict[str, str]) -> None:
    contexts = nifi.call("GET", "/flow/parameter-contexts")["parameterContexts"]
    context_id = next(c["id"] for c in contexts if c["component"]["name"] == GROUP)
    context = nifi.call("GET", f"/parameter-contexts/{context_id}")
    request = nifi.call(
        "POST",
        f"/parameter-contexts/{context_id}/update-requests",
        {
            "revision": context["revision"],
            "id": context_id,
            "component": {
                "id": context_id,
                "parameters": [{"parameter": {"name": k, "value": v, "sensitive": False}} for k, v in values.items()],
            },
        },
    )["request"]
    path = f"/parameter-contexts/{context_id}/update-requests/{request['requestId']}"
    finished = nifi.wait("the parameters to change", lambda: (r := nifi.call("GET", path)["request"])["complete"] and r)
    nifi.call("DELETE", path)
    if finished.get("failureReason"):
        raise NifiError(f"parameters not changed: {finished['failureReason']}")


def _active(nifi: Nifi, group_id: str) -> int:
    status = nifi.call("GET", f"/flow/process-groups/{group_id}/status")["processGroupStatus"]
    return status["aggregateSnapshot"]["activeThreadCount"]


def queued(nifi: Nifi, group_id: str) -> dict[str, int]:
    """Waiting flow files per relationship: ``failure`` is the queue an operator has to look at."""
    waiting = {"success": 0, "failure": 0}
    for connection in nifi.flow(group_id)["connections"]:
        count = connection["status"]["aggregateSnapshot"]["flowFilesQueued"]
        for relationship in connection["component"]["selectedRelationships"]:
            waiting[relationship] += count
    return waiting


def errors(nifi: Nifi, group_id: str, *, after: int = -1) -> dict[int, str]:
    """NiFi's error bulletins by id. GetMongo reports a failed read only there, not as a failed file."""
    board = nifi.call("GET", "/flow/bulletin-board", groupId=group_id, after=after)["bulletinBoard"]
    found = [entry["bulletin"] for entry in board["bulletins"] if entry.get("bulletin")]
    return {b["id"]: f"{b['sourceName']}: {b['message'][:400]}" for b in found if b["level"] == "ERROR"}


def run_flow(nifi: Nifi, window: Window, *, timeout: float = 600) -> dict[str, Any]:
    """Runs the flow once for a window and waits until every file is written or has failed."""
    group = nifi.group()
    if group is None:
        raise NifiError("the flow is not deployed; run: python -m ingestion.nifi.claims_poc deploy")
    group_id, prefix = group["id"], run_prefix(window)
    _set_parameters(nifi, {"window.start": instant(window.start), "window.end": instant(window.end), "prefix": prefix})
    for name in (HASH, S3):
        nifi.wait(
            f"{name!r} to run again",
            lambda name=name: nifi.processor(group_id, name)["component"]["state"] == "RUNNING",  # type: ignore[misc]
        )
    reader = nifi.processor(group_id, MONGO)["id"]
    seen = max(errors(nifi, group_id), default=-1)
    began = time.monotonic()
    nifi.set_state("processors", reader, "RUN_ONCE")

    def drained() -> dict[str, int] | None:
        if nifi.processor(group_id, MONGO)["component"]["state"] != "STOPPED" or _active(nifi, group_id):
            return None
        waiting = queued(nifi, group_id)
        return None if waiting["success"] else waiting

    waiting = nifi.wait("the flow to drain", drained, timeout)
    duration = round(time.monotonic() - began, 3)
    problems = list(errors(nifi, group_id, after=seen).values())
    return {
        "status": "FAILED" if waiting["failure"] or problems else "SUCCESS",
        "prefix": prefix,
        "failed_files": waiting["failure"],
        "errors": problems,
        "duration_s": duration,
    }


class PrefixedStore(S3ObjectStore):
    """Keeps the comparison's Python files out of the platform's Bronze paths."""

    def __init__(self, store: S3ObjectStore, prefix: str) -> None:
        super().__init__(store.bucket, store._client)
        self.prefix = prefix

    def put(self, key: str, data: bytes) -> None:
        super().put(self.prefix + key, data)

    def get(self, key: str) -> bytes:
        return super().get(self.prefix + key)

    def copy(self, source_key: str, target_key: str) -> None:
        super().copy(self.prefix + source_key, self.prefix + target_key)

    def list(self, prefix: str) -> list[str]:
        return [key.removeprefix(self.prefix) for key in super().list(self.prefix + prefix)]

    def delete(self, keys: Iterable[str]) -> None:
        super().delete([self.prefix + key for key in keys])


def run_python(store: S3ObjectStore, window: Window, kind: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """The production reader and Parquet writer for the same window, without the metadata store."""
    contract = contracts.load(CONTRACT)
    source = MongoSource(contract) if kind == "mongo" else ClaimsApiSource.from_env(contract)
    found: list[dict[str, Any]] = []
    began = time.monotonic()
    try:
        writer = BatchWriter(
            PrefixedStore(store, f"{PYTHON_PREFIX}{kind}/"),
            contract,
            batch_id(contract.source_system, contract.source_entity, window),
            window.end,
        )
        writer.reset_staging()
        for chunk in source.read(window, DOCUMENTS_PER_FILE):
            writer.stage(chunk)
            found.extend(json_util.loads(row[RAW_DOCUMENT_COLUMN]) for row in chunk)
        files = writer.publish()
    finally:
        source.close()
    duration = round(time.monotonic() - began, 3)
    return {"duration_s": duration, "files": len(files), "bytes": writer.bytes, "rows": writer.rows}, found


def compare(nifi: Nifi, window: Window, *, rounds: int) -> dict[str, Any]:
    store = S3ObjectStore.bronze_from_env()
    timings: dict[str, list[float]] = {"nifi": [], "python_mongo": [], "python_api": []}
    details: dict[str, Any] = {}
    reference: list[dict[str, Any]] = []
    for _ in range(rounds):
        details["nifi"] = run_flow(nifi, window)
        timings["nifi"].append(details["nifi"]["duration_s"])
        for kind in ("mongo", "api"):
            details[f"python_{kind}"], found = run_python(store, window, kind)
            timings[f"python_{kind}"].append(details[f"python_{kind}"]["duration_s"])
            reference = found if kind == "mongo" else reference
    files = {key: store.get(key) for key in store.list(details["nifi"]["prefix"])}
    details["nifi"] |= {"files": len(files), "bytes": sum(map(len, files.values()))}
    content = difference(reference, [d for data in files.values() for d in documents(data)])
    identical = not any(content[key] for key in ("missing", "unexpected", "duplicates", "different"))
    return {
        "window": [instant(window.start), instant(window.end)],
        "rounds": rounds,
        "identical_content": identical,
        "content": content,
        "median_s": {side: round(statistics.median(values), 3) for side, values in timings.items()},
        "timings_s": timings,
        "details": details,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ingestion.nifi.claims_poc", description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("deploy", help="create the flow, replacing an earlier version")
    commands.add_parser("remove", help="delete the flow")
    for name in ("run", "compare"):
        command = commands.add_parser(name)
        command.add_argument("--window-start", type=datetime.fromisoformat, required=True, help="inclusive, with zone")
        command.add_argument("--window-end", type=datetime.fromisoformat, required=True, help="exclusive, with zone")
        if name == "compare":
            command.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args(argv)
    if args.command in ("run", "compare") and (args.window_start.tzinfo is None or args.window_end.tzinfo is None):
        parser.error("the window bounds need a time zone, for example 2026-12-01T00:00:00Z")

    nifi = Nifi.from_env()
    result: dict[str, Any]
    if args.command == "deploy":
        result = {"status": "SUCCESS", "process_group": deploy(nifi)}
    elif args.command == "remove":
        remove(nifi)
        result = {"status": "SUCCESS"}
    elif args.command == "run":
        result = run_flow(nifi, Window(args.window_start, args.window_end))
    else:
        result = compare(nifi, Window(args.window_start, args.window_end), rounds=args.rounds)
    print(json.dumps(result, indent=2))
    return 0 if result.get("status", "SUCCESS") == "SUCCESS" and result.get("identical_content", True) else 1


if __name__ == "__main__":
    sys.exit(main())
