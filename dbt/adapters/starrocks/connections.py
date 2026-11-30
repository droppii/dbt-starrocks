#! /usr/bin/python3
# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https:#www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from contextlib import contextmanager
import os
import re
import time
from pathlib import Path

import mysql.connector
from mysql.connector.constants import FieldType

import dbt.exceptions
import dbt_common.exceptions
from dataclasses import dataclass

from dbt.adapters.contracts.connection import (
    Credentials,
    AdapterResponse,
    Connection
)
from dbt.adapters.sql import SQLConnectionManager
from dbt.adapters.events.logging import AdapterLogger
from typing import Optional, Union

from dbt.adapters.starrocks.writer_fence import FENCE_ENV, current_fence, WriterFenceError, sql_admission

logger = AdapterLogger("starrocks")

_DBT_SQL_COMMENT = re.compile(r"^\s*/\*\s*\{[^*]*\}\s*\*/")
_LIST_SCHEMAS = "select distinct schema_name from information_schema.schemata"
# A narrow allowlist for dbt startup. Changes to the metadata macro fail closed.
_LIST_RELATIONS = re.compile(
    r"""select null as "database", tbl.table_name as name, tbl.table_schema as "schema", """
    r"""case when tbl.table_type = 'BASE TABLE' or tbl.table_type = 'TABLE' then 'table' """
    r"""when tbl.table_type = 'VIEW' and mv.table_name is null then 'view' """
    r"""when tbl.table_type = 'VIEW' and mv.table_name is not null then 'materialized_view' """
    r"""when tbl.table_type = 'SYSTEM VIEW' then 'system_view' else 'unknown' end as table_type """
    r"""from information_schema.tables tbl left join default_catalog.information_schema.materialized_views mv """
    r"""on tbl.TABLE_SCHEMA = mv.TABLE_SCHEMA and tbl.TABLE_NAME = mv.TABLE_NAME """
    r"""where tbl.table_schema = '[a-z0-9_]+'""",
    re.IGNORECASE,
)


def _write_evidence(name):
    directory = os.environ.get("DBT_STARROCKS_WRITE_EVIDENCE_DIR")
    if directory:
        (Path(directory) / name).touch()


@dataclass
class StarRocksCredentials(Credentials):
    host: Optional[str] = None
    port: Optional[int] = None
    catalog: Optional[str] = 'default_catalog'
    database: Optional[str] = None
    schema: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    charset: Optional[str] = None
    version: Optional[str] = None
    use_pure: Optional[str] = None
    is_async: Optional[bool] = False
    async_query_timeout: Optional[int] = 300
    poll_interval: Optional[int] = 1
    poll_max_delay: Optional[int] = 600
    poll_factor: Optional[float] = 2.0
    auth_plugin: Optional[str] = ''
    
    def __init__(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)

    def __post_init__(self):
        # starrocks classifies database and schema as the same thing
        if (
            self.database is not None and
            self.database != self.schema
        ):
            raise dbt_common.exceptions.DbtRuntimeError(
                f"    schema: {self.schema} \n"
                f"    database: {self.database} \n"
                f"On StarRocks, database must be omitted or have the same value as"
                f" schema."
            )

    @property
    def type(self):
        return 'starrocks'

    @property
    def unique_field(self):
        return self.schema

    def _connection_keys(self):
        """
        Returns an iterator of keys to pretty-print in 'dbt debug'
        """
        return (
            "host",
            "port",
            "schema",
            "catalog",
            "username",
            "use_pure",
            "is_async",
            "async_query_timeout",
            "poll_interval",
            "poll_max_delay",
            "poll_factor",
            "auth_plugin",
        )


def _parse_version(result):
    default_version = (999, 999, 999)
    first_part = None

    if '-' in result:
        first_part = result.split('-')[0]
    if ' ' in result:
        first_part = result.split(' ')[0]

    if first_part and len(first_part.split('.')) == 3:
        return int(first_part[0]), int(first_part[2]), int(first_part[4])

    return default_version


class StarRocksConnectionManager(SQLConnectionManager):
    TYPE = 'starrocks'
    TYPE_CODE_TO_NAME = {
        FieldType.DECIMAL: "decimal",
        FieldType.NEWDECIMAL: "decimal",
        FieldType.TINY: "tinyint",
        FieldType.SHORT: "smallint",
        FieldType.LONG: "int",
        FieldType.INT24: "int",
        FieldType.LONGLONG: "bigint",
        FieldType.FLOAT: "float",
        FieldType.DOUBLE: "double",
        FieldType.DATE: "date",
        FieldType.DATETIME: "datetime",
        FieldType.TIMESTAMP: "datetime",
        FieldType.TIME: "varchar",
        FieldType.YEAR: "smallint",
        FieldType.VARCHAR: "varchar",
        FieldType.VAR_STRING: "varchar",
        FieldType.STRING: "varchar",
        FieldType.BLOB: "varbinary",
        FieldType.BIT: "tinyint",
        FieldType.JSON: "json",
    }

    @classmethod
    def data_type_code_to_name(cls, type_code: Union[int, str]) -> str:
        if isinstance(type_code, str):
            return type_code.lower()

        data_type = cls.TYPE_CODE_TO_NAME.get(type_code)
        if data_type:
            return data_type

        mysql_type_name = FieldType.get_info(type_code)
        if mysql_type_name:
            return mysql_type_name.lower()

        logger.warning("Unknown StarRocks data type code: %s", type_code)
        return str(type_code)

    @classmethod
    def open(cls, connection):
        if connection.state == 'open':
            logger.debug('Connection is already open, skipping open.')
            return connection

        credentials = cls.get_credentials(connection.credentials)
        kwargs = {"host": credentials.host, "username": credentials.username,
                  "password": credentials.password, "database": credentials.catalog + "." + credentials.schema, "auth_plugin":credentials.auth_plugin}

        kwargs["buffered"] = True
        if FENCE_ENV in os.environ:
            kwargs.update(connection_timeout=5, read_timeout=20, write_timeout=5)

        if credentials.port:
            kwargs["port"] = credentials.port

        if credentials.use_pure in ["true", "True"]:
            kwargs["use_pure"] = True

        try:
            connection.handle = mysql.connector.connect(**kwargs)
            connection.state = 'open'
        except mysql.connector.Error:
            if FENCE_ENV in os.environ:
                # This profile targets an existing database. The fallback below
                # would issue DDL outside the normal SQL admission path.
                raise

            try:
                logger.debug("Failed connection without supplying the `database`. "
                             "Trying again with `database` included.")

                # Try again with the database included
                database_toBeCreated = kwargs["database"]
                kwargs["database"] = "information_schema"

                connection.handle = mysql.connector.connect(**kwargs)
                connection.state = 'open'

                mycursor = connection.handle.cursor()

                _write_evidence("write-possible")
                mycursor.execute("CREATE DATABASE " + database_toBeCreated)
                kwargs["database"] = database_toBeCreated

                connection.handle = mysql.connector.connect(**kwargs)
                connection.state = 'open'

            except mysql.connector.Error as e:

                logger.debug("Got an error when attempting to open a StarRocks "
                             "connection: '{}'".format(e))

                connection.handle = None
                connection.state = 'fail'

                raise dbt_common.exceptions.ConnectionError(str(e))

        if credentials.version is None:
            cursor = connection.handle.cursor()
            try:
                cursor.execute("select current_version()")
                connection.handle.server_version = _parse_version(
                    cursor.fetchone()[0])
            except Exception as e:
                logger.debug(
                    "Got an error when obtain StarRocks version exception: '{}'".format(e))
        else:
            version = credentials.version.strip().split('.')
            if len(version) == 3:
                connection.handle.server_version = (
                    int(version[0]), int(version[1]), int(version[2]))
            elif len(version) == 2:
                connection.handle.server_version = (
                    int(version[0]), int(version[1]), 0)
            else:
                logger.debug("Config version '{}' is invalid".format(version))

        return connection

    def add_query(self, sql, *args, **kwargs):
        evidence_enabled = os.environ.get("DBT_STARROCKS_WRITE_EVIDENCE_DIR")
        fence = current_fence()
        if not evidence_enabled and fence is None:
            return super().add_query(sql, *args, **kwargs)
        statement = " ".join(_DBT_SQL_COMMENT.sub("", sql, count=1).split())
        list_relations = _LIST_RELATIONS.fullmatch(statement)
        if evidence_enabled and not list_relations and statement.lower() != _LIST_SCHEMAS:
            # Latch before sending any statement outside the exact startup allowlist.
            _write_evidence("write-possible")

        identity = None
        kind = None
        if fence is not None:
            if time.time() >= fence.deadline:
                raise WriterFenceError("StarRocks writer admission deadline reached")
            kind, task_name, primary_table = sql_admission(_DBT_SQL_COMMENT.sub("", sql, count=1))
            if kind:
                identity = fence.begin(kind, identity=task_name, primary_table=primary_table)
        try:
            result = super().add_query(sql, *args, **kwargs)
        except dbt_common.exceptions.DbtDatabaseError as exc:
            if evidence_enabled and list_relations and "planner use long time" in str(exc).lower():
                _write_evidence("catalog-planner-failed")
            raise
        if identity is not None and kind == "sync":
            fence.finish(identity)
        return result

    @classmethod
    def get_credentials(cls, credentials):
        return credentials

    def cancel(self, connection: Connection):
        connection.handle.close()

    @contextmanager
    def exception_handler(self, sql):
        try:
            yield

        except mysql.connector.DatabaseError as e:
            logger.debug('StarRocks error: {}'.format(str(e)))

            try:
                self.rollback_if_open()
            except mysql.connector.Error:
                logger.debug("Failed to release connection!")
                pass

            raise dbt_common.exceptions.DbtDatabaseError(str(e).strip()) from e

        except Exception as e:
            logger.debug("Error running SQL: {}", sql)
            logger.debug("Rolling back transaction.")
            self.rollback_if_open()
            if isinstance(e, dbt.exceptions.DbtRuntimeError):
                # during a sql query, an internal to dbt exception was raised.
                # this sounds a lot like a signal handler and probably has
                # useful information, so raise it without modification.
                raise

            raise dbt_common.exceptions.DbtRuntimeError(str(e)) from e

    @classmethod
    def get_response(cls, cursor) -> AdapterResponse:
        code = "SUCCESS"
        num_rows = 0

        if cursor is not None and cursor.rowcount is not None:
            num_rows = cursor.rowcount

        # There's no real way to get the status from the mysql-connector-python driver.
        # So just return the default value.
        return AdapterResponse(
            _message="{} {}".format(code, num_rows),
            rows_affected=num_rows,
            code=code
        )

    def add_begin_query(self):
        return self.add_query("", auto_begin=False)
    
    def begin(self):
        """
        Override BEGIN for StarRocks — skip explicit transactions entirely.
        """
        # Do NOT call super().begin() — we don't want to send 'BEGIN' to StarRocks
        self.transaction_open = False
        return

    def commit(self):
        """
        Override COMMIT for StarRocks — skip committing since no transaction was opened.
        """
        # Do nothing — prevents dbt-core from raising 'no transaction open'
        self.transaction_open = False
        return

    def rollback(self):
        """
        Override ROLLBACK for StarRocks — skip rollback since no transaction was opened.
        """
        self.transaction_open = False
        return
