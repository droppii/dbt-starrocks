"""Durable SQL admission for the scheduled StarRocks writer."""

import json
import os
import re
import time
from functools import lru_cache
from threading import Lock
from uuid import uuid4

FENCE_ENV = "DBT_STARROCKS_WRITER_INVOCATION"
DEADLINE_ENV = "DBT_STARROCKS_WRITER_DEADLINE"
LOCK_BLOB = "starrocks-writers/shared-marts.json"
LOCK_LIMIT = 16384
ID = re.compile(r"[0-9a-f]{32}")
TABLE = re.compile(r"[a-z0-9_]{1,64}")
POD = re.compile(r"[a-z0-9][a-z0-9.-]{0,252}")
KINDS = {"sync", "ctas", "private-ctas", "insert"}
PROBE_TASK = "ffffffffffffffffffffffffffffffff"
PRIVATE_TABLE = re.compile(r"[a-z0-9_]{1,19}__dbt_backup_[0-9a-f]{32}")
_mutation = Lock()
_TARGET = r"(?:`marts`\.)?`([a-z0-9_]{1,64})`"
_SUBMIT = re.compile(r"submit /\*\+set_var\(query_timeout=\d+\)\*/ task ([0-9a-f]{32}) as (.+)", re.I)
_CTAS = re.compile(r"create table " + _TARGET + r"(?=\s|\()", re.I)
_INSERT = re.compile(r"insert into " + _TARGET + r"(?=\s|\()", re.I)
_DROP = re.compile(r"drop (?:table|view) if exists " + _TARGET + r"$", re.I)
_SYNC = re.compile(
    r"(?:create (?:or replace )?view " + _TARGET + r" as "
    r"|alter table " + _TARGET + r" swap with `[a-z0-9_]{1,64}`$)", re.I,
)


class WriterFenceError(RuntimeError):
    pass


def sql_admission(sql):
    """Allow the SQL shapes emitted by the scheduled marts materializations."""
    import sqlparse

    if not sql.strip():
        return None, None, None
    statements = sqlparse.split(sql)
    if len(statements) != 1:
        raise WriterFenceError("Unsupported multi-statement StarRocks writer SQL")
    statement = " ".join(sql.strip().removesuffix(";").split())
    lower = statement.lower()
    if lower.startswith(("show ", "desc ", "describe ")) or (
        lower.startswith("select ") and not re.search(r"\binto\b", lower)
    ):
        return None, None, None
    if match := _SUBMIT.fullmatch(statement):
        identity, task_sql = match.groups()
        if ctas := _CTAS.match(task_sql):
            kind = "private-ctas" if PRIVATE_TABLE.fullmatch(ctas[1]) else "ctas"
            return kind, identity, None
        if insert := _INSERT.match(task_sql):
            return "insert", identity, insert[1]
    if drop := _DROP.fullmatch(statement):
        table = drop[1]
        if "__dbt_backup" not in table.lower() or PRIVATE_TABLE.fullmatch(table):
            return "sync", None, None
    if _SYNC.match(statement):
        return "sync", None, None
    raise WriterFenceError("Unsupported SQL in the scheduled StarRocks writer")


def new_owner(pod, invocation, deadline):
    return {
        "schema_version": 2, "pod": pod, "invocation": invocation,
        "deadline": deadline, "phase": "open", "pending": {},
        "primary_tables": [],
    }


def valid_owner(owner):
    if not isinstance(owner, dict):
        return False
    pod, invocation = owner.get("pod"), owner.get("invocation")
    pending, tables = owner.get("pending"), owner.get("primary_tables")
    return (
        type(owner.get("schema_version")) is int and owner["schema_version"] == 2
        and isinstance(pod, str) and POD.fullmatch(pod)
        and isinstance(invocation, str) and ID.fullmatch(invocation)
        and type(owner.get("deadline")) is int and owner["deadline"] > 0
        and owner.get("phase") in ("open", "draining", "settled")
        and isinstance(tables, list) and all(isinstance(t, str) and TABLE.fullmatch(t) for t in tables)
        and len(tables) == len(set(tables))
        and isinstance(pending, dict) and len(pending) <= 64
        and all(ID.fullmatch(key) and isinstance(kind, str) and kind in KINDS for key, kind in pending.items())
        and (owner["phase"] != "settled" or not pending)
    )


def blob_client():
    from azure.storage.blob import BlobClient

    return BlobClient.from_connection_string(
        os.environ["AZURE_STORAGE_CONNECTION_STRING"], "dbt-metadata", LOCK_BLOB,
        retry_total=0, connection_timeout=3, read_timeout=4,
    )


def read_owner(blob):
    download = blob.download_blob(offset=0, length=LOCK_LIMIT + 1, timeout=4)
    payload = download.readall()
    if len(payload) > LOCK_LIMIT:
        raise WriterFenceError("Writer lock exceeds the supported size")

    def unique_fields(pairs):
        record = dict(pairs)
        if len(record) != len(pairs):
            raise ValueError("Duplicate writer lock fields")
        return record

    return json.loads(payload, object_pairs_hook=unique_fields), download.properties.etag


def replace_owner(blob, owner, etag):
    from azure.core import MatchConditions

    return blob.upload_blob(
        json.dumps(owner), overwrite=True, etag=etag,
        match_condition=MatchConditions.IfNotModified, timeout=4,
    )["etag"]


class WriterFence:
    def __init__(self, blob, invocation, deadline):
        self.blob = blob
        self.invocation = invocation
        self.deadline = deadline

    def _change(self, action, *, admitting=False):
        # Each dbt process serializes its threads. The Blob ETag fences other
        # processes, including the guard and a concurrent recovery attempt.
        with _mutation:
            owner, etag = read_owner(self.blob)
            if (
                not valid_owner(owner) or owner["invocation"] != self.invocation
                or owner["deadline"] != self.deadline or owner["phase"] == "settled"
            ):
                raise WriterFenceError("StarRocks writer no longer owns the open lock")
            if admitting and (owner["phase"] != "open" or time.time() >= self.deadline):
                raise WriterFenceError("StarRocks writer admission deadline reached")
            action(owner)
            return replace_owner(self.blob, owner, etag)

    def begin(self, kind, *, identity=None, primary_table=None):
        identity = identity or uuid4().hex

        def record(owner):
            pending = owner["pending"]
            if identity in pending or len(pending) >= 64:
                raise WriterFenceError("Writer evidence is duplicated or full")
            pending[identity] = kind
            if primary_table and primary_table not in owner["primary_tables"]:
                owner["primary_tables"].append(primary_table)

        self._change(record, admitting=True)
        return identity

    def finish(self, identity):
        self._change(lambda owner: owner["pending"].pop(identity))

    def drain(self):
        self._change(lambda owner: owner.update(phase="draining"))

    def seal(self):
        def settle(owner):
            if owner["pending"]:
                raise WriterFenceError("Writer has unresolved SQL")
            owner["phase"] = "settled"

        return self._change(settle)


@lru_cache(maxsize=1)
def _open_fence(invocation, deadline):
    return WriterFence(blob_client(), invocation, deadline)


def current_fence():
    invocation = os.environ.get(FENCE_ENV)
    if invocation is None:
        return None
    if not ID.fullmatch(invocation):
        raise WriterFenceError("Invalid StarRocks writer invocation")
    return _open_fence(invocation, int(os.environ[DEADLINE_ENV]))


def task_query(identity):
    if not ID.fullmatch(identity):
        raise WriterFenceError("Invalid StarRocks task name")
    return (
        "SELECT QUERY_ID, STATE, FINISH_TIME, ERROR_MESSAGE, PROGRESS "
        "FROM information_schema.task_runs "
        f"WHERE `DATABASE` = 'marts' AND TASK_NAME = '{identity}' LIMIT 2"
    )


def load_query(label):
    return (
        "SELECT STATE, RUNTIME_DETAILS FROM information_schema.loads "
        f"WHERE DB_NAME = 'marts' AND LABEL = '{label}' LIMIT 2"
    )


def task_is_settled(rows, kind, query):
    if len(rows) != 1 or kind == "sync":
        return False
    row = rows[0]
    state, query_id = row.get("STATE"), row.get("QUERY_ID")
    if not row.get("FINISH_TIME") or state not in {"SUCCESS", "FAILED"}:
        return False
    if kind == "private-ctas" and state == "FAILED":
        # This one-off task can only touch its invocation-specific relation.
        return True
    if not isinstance(query_id, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", query_id):
        return False
    # StarRocks 3.5 internal INSERT (including CTAS) derives this exact
    # label from the task's query ID. Task success can precede visibility.
    label = "insert_" + query_id
    loads = query(load_query(label))
    if len(loads) != 1:
        return False
    try:
        transaction_id = json.loads(loads[0]["RUNTIME_DETAILS"])["txn_id"]
    except (TypeError, ValueError, KeyError):
        return False
    if type(transaction_id) is not int or transaction_id <= 0:
        return False
    transactions = query(f"SHOW TRANSACTION FROM marts WHERE ID = {transaction_id}")
    terminal = {"VISIBLE"} if state == "SUCCESS" else {"VISIBLE", "ABORTED"}
    return (
        len(transactions) == 1 and transactions[0].get("Label") == label
        and transactions[0].get("TransactionStatus") in terminal
    )
