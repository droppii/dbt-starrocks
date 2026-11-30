from hashlib import md5
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from jinja2 import Environment

from dbt.adapters.sql import SQLConnectionManager
from dbt.adapters.starrocks.connections import StarRocksConnectionManager
from dbt.adapters.starrocks.writer_fence import WriterFenceError, sql_admission, task_is_settled


TASK = "a" * 32
SUBMIT = f"submit /*+set_var(query_timeout=600)*/ task {TASK} as "
QUERY_ID = "e882173d-ecc8-11f1-a227-9aea5ea35a4d"


@pytest.mark.parametrize(("sql", "kind", "table"), [
    ("SELECT * FROM information_schema.task_runs", None, None),
    ("SHOW TRANSACTION FROM marts WHERE ID = 7", None, None),
    ("drop table if exists `marts`.`fact_order_info__dbt_tmp`;", "sync", None),
    ("CREATE OR REPLACE VIEW `marts`.`sample` AS SELECT 1", "sync", None),
    ("alter table `marts`.`sample` swap with `other`;", "sync", None),
    (SUBMIT + "CREATE TABLE `marts`.`sample` AS WITH test AS (SELECT 1) SELECT * FROM test", "ctas", None),
    (SUBMIT + "insert into `marts`.`sample` (id) SELECT 1", "insert", "sample"),
])
def test_sql_admission_current_materialization_shapes(sql, kind, table):
    assert sql_admission(sql) == (kind, TASK if sql.startswith(SUBMIT) else None, table)


@pytest.mark.parametrize("sql", [
    "SELECT 1; DELETE FROM marts.sample",
    "SELECT * FROM marts.sample INTO OUTFILE 's3://example/sample'",
    "INSERT INTO `marts`.`sample` VALUES (1)",
    "DROP TASK since_unknown",
    "DROP TABLE IF EXISTS `marts`.`fact_gift_promotion__dbt_backup`",
    "ALTER TABLE `marts`.`sample` ADD COLUMN extra INT",
    SUBMIT + "CREATE TABLE `other_schema`.`sample` AS SELECT 1",
])
def test_unsupported_write_fails_closed(sql):
    with pytest.raises(WriterFenceError):
        sql_admission(sql)


def test_sql_admission_is_durable_before_submit_and_never_clears_on_response_loss():
    fence = Mock(deadline=10**12)
    manager = object.__new__(StarRocksConnectionManager)

    def dispatch(*args, **kwargs):
        fence.begin.assert_called_once_with("ctas", identity=TASK, primary_table=None)
        raise OSError("lost submit response")

    with patch("dbt.adapters.starrocks.connections.current_fence", return_value=fence):
        with patch.object(SQLConnectionManager, "add_query", side_effect=dispatch):
            with pytest.raises(OSError):
                manager.add_query(SUBMIT + "create table `marts`.`sample` as select 1")
    fence.finish.assert_not_called()


def test_blob_failure_before_admission_prevents_sql_dispatch():
    fence = Mock(deadline=10**12)
    fence.begin.side_effect = OSError("storage response lost")
    manager = object.__new__(StarRocksConnectionManager)
    with patch("dbt.adapters.starrocks.connections.current_fence", return_value=fence):
        with patch.object(SQLConnectionManager, "add_query") as dispatch:
            with pytest.raises(OSError):
                manager.add_query("drop table if exists `marts`.`sample`;")
            dispatch.assert_not_called()


def test_load_identity_mismatch_is_unresolved_even_when_transaction_is_visible():
    task = {"STATE": "SUCCESS", "FINISH_TIME": "now", "QUERY_ID": QUERY_ID}
    query = Mock(side_effect=[
        [{"RUNTIME_DETAILS": '{"txn_id": 22}'}],
        [{"Label": "another", "TransactionStatus": "VISIBLE"}],
    ])
    assert not task_is_settled([task], "ctas", query)


def test_isolated_failed_backup_preserves_retry_even_without_load_history():
    task = {"STATE": "FAILED", "FINISH_TIME": "now", "QUERY_ID": QUERY_ID}
    query = Mock()
    assert task_is_settled([task], "private-ctas", query)
    query.assert_not_called()


def test_promotion_swap_preserves_live_relation_on_candidate_failure_and_uses_a_new_name():
    path = Path(__file__).resolve().parents[2] / "dbt/include/starrocks/macros/materializations/table.sql"
    body = path.read_text(encoding="utf-8").split("{% materialization table, adapter='starrocks' %}", 1)[1]
    template = Environment(extensions=["jinja2.ext.do"]).from_string(body.split("{% endmaterialization %}")[0])
    events = []
    live = SimpleNamespace(identifier="dim_promotion_order_condition", is_table=True)
    live.incorporate = lambda type=None, path=None: path["identifier"] if path else live

    def run(invocation, fail):
        def statement(_, caller):
            events.append(("create", caller().strip()))
            if fail:
                raise RuntimeError("candidate did not settle")
            return ""

        return template.render(
            this=live, target=SimpleNamespace(catalog="default_catalog"),
            config={"on_table_exists": "swap"}, load_cached_relation=lambda _: live,
            model={"unique_id": "model.promotion", "compiled_code": "select 1"},
            invocation_id=invocation, local_md5=lambda text: md5(text.encode()).hexdigest(),
            run_hooks=lambda _: "", statement=statement,
            starrocks__create_table_as=lambda _, name, code: name,
            starrocks__exchange_relation=lambda _, name: events.append(("swap", name)),
            adapter=SimpleNamespace(drop_relation=lambda name: events.append(("drop", name))),
            **{"return": lambda _: ""},
        )

    with pytest.raises(RuntimeError, match="did not settle"):
        run("first", True)
    assert [action for action, _ in events] == ["create"]
    first_candidate = events[0][1]
    events.clear()
    run("second", False)
    assert [action for action, _ in events] == ["create", "swap", "drop"]
    candidate = events[0][1]
    assert all(name == candidate for _, name in events)
    assert candidate != first_candidate
