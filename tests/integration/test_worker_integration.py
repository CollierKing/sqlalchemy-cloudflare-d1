"""Integration tests for the SQLAlchemy D1 Python Worker.

These tests start the worker using `pywrangler dev` and make HTTP requests
to verify the WorkerConnection class works correctly with D1 bindings.

The tests mirror those in test_restapi_integration.py to ensure parity
between the REST API and Worker binding approaches.

Requires: pywrangler dev running with --local flag for local D1 database.
"""

import pytest
import requests


# MARK: - Worker Connection Tests (DBAPI Level)


class TestWorkerConnection:
    """Test WorkerConnection via Worker HTTP endpoints.

    These tests mirror the TestD1Connection tests in test_restapi_integration.py.
    """

    def test_connection_can_execute_select(self, dev_server):
        """Test basic SELECT query - mirrors REST API test."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/select")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "select"
        assert data["success"] is True
        assert data["row"][0] == 1

    def test_connection_can_query_sqlite_master(self, dev_server):
        """Test querying sqlite_master - mirrors REST API test."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqlite-master")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlite_master"
        assert data["success"] is True
        assert isinstance(data["tables"], list)

    def test_cursor_description_populated(self, dev_server):
        """Test cursor description - mirrors REST API test."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/cursor-description")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "cursor_description"
        assert data["success"] is True
        assert data["description"] == ["num", "txt"]

    def test_create_insert_select_drop(self, dev_server):
        """Test CRUD cycle - mirrors REST API test.

        Note: Worker binding raw() doesn't return meta with changes count,
        so we can't verify insert_rowcount. We verify the data was inserted
        by checking the SELECT results.
        """
        port = dev_server
        response = requests.get(f"http://localhost:{port}/crud")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "crud"
        # Note: success may be False due to insert_rowcount == 0 (raw() limitation)
        # But we verify the actual data is correct
        assert len(data["select_rows"]) == 1
        assert data["select_rows"][0][1] == "test_row"
        assert data["select_rows"][0][2] == 42

    def test_parameterized_query(self, dev_server):
        """Test parameterized queries - mirrors REST API test."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/parameterized")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "parameterized"
        assert data["success"] is True
        assert len(data["query_result"]) == 1
        assert data["query_result"][0][0] == "Alice"


# MARK: - Health Check Tests


class TestHealthCheck:
    """Test the health check endpoint."""

    def test_health_check_returns_healthy(self, dev_server):
        """GET /health should return healthy status."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/health")

        assert response.status_code == 200
        data = response.json()

        assert data["status"] == "healthy"
        assert data["database"] == "connected"
        assert data["value"] == 1


# MARK: - Index/Documentation Tests


class TestIndex:
    """Test the index/documentation endpoint."""

    def test_index_returns_documentation(self, dev_server):
        """GET / should return API documentation."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/")

        assert response.status_code == 200
        data = response.json()

        assert "endpoints" in data
        assert "package" in data
        assert data["package"] == "sqlalchemy-cloudflare-d1"
        assert data["connection_type"] == "WorkerConnection (D1 binding)"

    def test_unknown_endpoint_returns_index(self, dev_server):
        """GET /unknown should return index documentation."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/unknown")

        assert response.status_code == 200
        data = response.json()
        assert "endpoints" in data


# MARK: - SQLAlchemy Core Tests


class TestSQLAlchemyCore:
    """Test SQLAlchemy Core functionality via create_engine_from_binding().

    These tests verify that SQLAlchemy Core patterns work inside Workers
    without using raw SQL.
    """

    def test_sqlalchemy_select(self, dev_server):
        """Test SQLAlchemy Core SELECT using text()."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqlalchemy-select")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlalchemy_select"
        assert data["success"] is True
        assert data["row"][0] == 1

    def test_sqlalchemy_crud(self, dev_server):
        """Test SQLAlchemy Core CRUD without raw SQL.

        Uses Table, MetaData, insert(), select() - no raw SQL strings.
        """
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqlalchemy-crud")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlalchemy_crud"
        assert data["success"] is True
        assert len(data["rows"]) == 1
        assert data["rows"][0][1] == "test_row"
        assert data["rows"][0][2] == 42
        assert "id" in data["columns"]
        assert "name" in data["columns"]
        assert "value" in data["columns"]

    def test_sqlalchemy_composite_primary_key(self, dev_server):
        """Test SQLAlchemy creates a composite primary key table in Workers."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqlalchemy-composite-pk")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlalchemy_composite_pk"
        assert data["success"] is True
        assert data["row"] == ["tenant_a", "label_a", "value_a"]
        assert data["columns"] == ["tenant_id", "record_key", "value"]

    def test_sqlalchemy_reflect(self, dev_server):
        """Test SQLAlchemy table reflection with autoload_with."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqlalchemy-reflect")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlalchemy_reflect"
        assert data["success"] is True
        assert len(data["rows"]) == 1
        assert data["rows"][0][1] == "alice"

        # Check reflected columns
        column_names = [col["name"] for col in data["reflected_columns"]]
        assert "id" in column_names
        assert "username" in column_names
        assert "email" in column_names

    def test_sqlalchemy_reflect_constraints(self, dev_server):
        """Test SQLAlchemy reflection for foreign keys and unique constraints."""
        port = dev_server
        response = requests.get(
            f"http://localhost:{port}/sqlalchemy-reflect-constraints"
        )

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlalchemy_reflect_constraints"
        assert data["success"] is True

        assert data["foreign_keys"]
        foreign_key = data["foreign_keys"][0]
        assert foreign_key["constrained_columns"] == ["parent_id"]
        assert foreign_key["referred_schema"] is None
        assert foreign_key["referred_columns"] == ["id"]

        child_unique = data["unique_constraints"][0]
        assert child_unique["column_names"] == ["tenant_id", "record_key"]
        assert child_unique["name"] is not None
        assert {"name": None, "column_names": ["slug"]} in data[
            "parent_unique_constraints"
        ]


# MARK: - Empty Result Set Tests


class TestEmptyResultSet:
    """Test handling of empty result sets (fixes GitHub issue #4).

    These tests verify the fix for NoSuchColumnError on empty results
    works correctly with the Worker binding.
    """

    def test_empty_result_has_description(self, dev_server):
        """Test cursor.description is populated even with empty results."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/empty-result")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "empty_result"
        assert data["success"] is True
        assert data["row_count"] == 0
        assert data["description"] == ["id", "name", "value"]

    def test_empty_result_sqlalchemy(self, dev_server):
        """Test SQLAlchemy doesn't raise NoSuchColumnError on empty results."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/empty-result-sqlalchemy")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "empty_result_sqlalchemy"
        assert data["success"] is True
        assert data["row_count"] == 0


class TestJsonColumnFiltering:
    """Test filtering on JSON array columns using json_each and exists."""

    def test_json_filter_with_exists(self, dev_server):
        """Test filtering rows where JSON array contains a specific value."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/json-filter")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "json_filter"
        assert data["success"] is True
        assert data["matching_names"] == ["Alice", "Charlie"]

    def test_json_aggregate(self, dev_server):
        """Test aggregation after expanding JSON array with json_each."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/json-aggregate")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "json_aggregate"
        assert data["success"] is True
        assert data["tag_scores"]["data"] == 15
        assert data["tag_scores"]["javascript"] == 20
        assert data["tag_scores"]["python"] == 25
        assert data["tag_scores"]["tech"] == 30


class TestPandasToSql:
    """Test pandas DataFrame.to_sql() with D1 engine in Workers."""

    def test_pandas_to_sql_basic(self, dev_server):
        """Test basic pandas to_sql with append mode."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/pandas-to-sql")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "pandas_to_sql"
        assert data["success"] is True
        assert len(data["rows"]) == 3
        assert data["rows"][0] == ["Alice", 85]
        assert data["rows"][1] == ["Bob", 92]
        assert data["rows"][2] == ["Charlie", 78]

    def test_pandas_to_sql_upsert(self, dev_server):
        """Test pandas to_sql with OR REPLACE conflict handling."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/pandas-to-sql-upsert")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "pandas_to_sql_upsert"
        assert data["success"] is True
        assert len(data["rows"]) == 3
        assert data["rows"][0] == ["Alice", 100]  # Score replaced
        assert data["rows"][1] == ["Bob", 92]
        assert data["rows"][2] == ["Charlie", 78]

    def test_pandas_to_sql_json(self, dev_server):
        """Test pandas to_sql with stringified JSON columns."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/pandas-to-sql-json")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "pandas_to_sql_json"
        assert data["success"] is True
        assert len(data["rows"]) == 2
        assert data["rows"][0]["name"] == "service_a"
        assert data["rows"][0]["config"]["enabled"] is True
        assert data["rows"][0]["config"]["retries"] == 3
        assert data["rows"][1]["name"] == "service_b"
        assert data["rows"][1]["config"]["enabled"] is False


# MARK: - SQL Injection Prevention Tests


class TestSQLInjectionPrevention:
    """Test that parameterized queries prevent SQL injection attacks."""

    def test_sqli_string_parameter(self, dev_server):
        """Test SQL injection attempt in string parameter is safely escaped."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqli-string")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqli_string"
        assert data["success"] is True
        assert data["row_count"] == 0  # Should not return any rows

    def test_sqli_union_attack(self, dev_server):
        """Test UNION-based SQL injection is prevented."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqli-union")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqli_union"
        assert data["success"] is True
        assert data["row_count"] == 0  # Should not return table names

    def test_sqli_drop_table(self, dev_server):
        """Test DROP TABLE injection is prevented."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqli-drop")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqli_drop"
        assert data["success"] is True
        assert data["row_count"] == 0
        assert data["table_still_exists"] is True  # Table should NOT be dropped

    def test_sqli_orm_filter(self, dev_server):
        """Test SQL injection prevention with SQLAlchemy ORM queries."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqli-orm")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqli_orm"
        assert data["success"] is True
        assert data["malicious_row_count"] == 0  # Should not bypass auth
        assert data["legitimate_row_count"] == 1  # Normal query works

    def test_sqli_like_clause(self, dev_server):
        """Test SQL injection in LIKE clause is prevented."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqli-like")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqli_like"
        assert data["success"] is True
        assert data["malicious_row_count"] == 0
        assert data["legitimate_row_count"] == 2

    def test_sqli_extract_field(self, dev_server):
        """Test that an EXTRACT field cannot inject SQL."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqli-extract")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqli_extract"
        assert data["success"] is True
        assert data["malicious_field_rejected"] is True
        assert data["legitimate_row"] == [2026, 50]


# MARK: - Additional SQLAlchemy Core Tests


class TestSQLAlchemyCoreAdditional:
    """Additional SQLAlchemy Core tests for parity with REST API."""

    def test_sqlalchemy_upsert(self, dev_server):
        """Test INSERT ... ON CONFLICT DO UPDATE (upsert)."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqlalchemy-upsert")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlalchemy_upsert"
        assert data["success"] is True
        assert data["row"][1] == "Updated"
        assert data["row"][2] == 2

    def test_sqlalchemy_get_table_names(self, dev_server):
        """Test dialect get_table_names works."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/sqlalchemy-get-tables")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "sqlalchemy_get_tables"
        assert data["success"] is True
        assert data["table_exists"] is True


# MARK: - Additional Empty Result Set Tests


class TestEmptyResultSetAdditional:
    """Additional empty result set tests for parity with REST API."""

    def test_empty_result_with_where_clause(self, dev_server):
        """Test empty result from WHERE clause that matches nothing."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/empty-result-where")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "empty_result_where"
        assert data["success"] is True
        assert data["row_count"] == 0
        assert data["description"] == ["id", "name"]


# MARK: - Additional JSON Column Filtering Tests


class TestJsonColumnFilteringAdditional:
    """Additional JSON filtering tests for parity with REST API."""

    def test_json_filter_multiple_values(self, dev_server):
        """Test filtering where JSON array contains any of multiple values."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/json-multiple-values")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "json_multiple_values"
        assert data["success"] is True
        assert len(data["matching_products"]) == 3
        assert "Widget A" in data["matching_products"]
        assert "Widget B" in data["matching_products"]
        assert "Widget C" in data["matching_products"]


# MARK: - Boolean Column Tests


class TestBooleanColumn:
    """Test boolean column handling (fixes GitHub issue #6).

    D1 stores booleans as TEXT strings ("true"/"false").
    The D1Boolean type processor converts these back to Python booleans.
    """

    def test_boolean_column_returns_python_bool(self, dev_server):
        """Test that boolean columns return Python bool, not str or int."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/boolean-column")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "boolean_column"
        assert data["success"] is True

        # Check types - should be actual booleans
        assert data["admin_is_admin"] is True
        assert data["admin_is_active"] is True
        assert data["user_is_admin"] is False
        assert data["user_is_active"] is True
        assert data["inactive_is_admin"] is False
        assert data["inactive_is_active"] is False

    def test_boolean_filter_with_python_bool(self, dev_server):
        """Test filtering by boolean values works correctly."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/boolean-filter")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "boolean_filter"
        assert data["success"] is True
        assert len(data["enabled_features"]) == 2
        assert "Feature A" in data["enabled_features"]
        assert "Feature C" in data["enabled_features"]
        assert len(data["disabled_features"]) == 1
        assert "Feature B" in data["disabled_features"]

    def test_boolean_nullable_column(self, dev_server):
        """Test nullable boolean columns handle NULL correctly."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/boolean-nullable")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "boolean_nullable"
        assert data["success"] is True
        assert data["user_a_verified"] is True
        assert data["user_b_verified"] is False
        assert data["user_c_verified"] is None  # NULL


# MARK: - NULL Parameter Handling Tests


class TestNullParameterHandling:
    """Test NULL parameter handling in Worker binding.

    Python None must be converted to JS null (not undefined) for D1.
    """

    def test_insert_null_string(self, dev_server):
        """Test inserting NULL into a String column."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/null-string")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "null_string"
        assert data["success"] is True
        assert data["row_with_value"] == "hello"
        assert data["row_with_null"] is None

    def test_insert_null_integer(self, dev_server):
        """Test inserting NULL into an Integer column."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/null-integer")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "null_integer"
        assert data["success"] is True
        assert data["row_with_value"] == 42
        assert data["row_with_null"] is None


# MARK: - LargeBinary Column Tests


class TestLargeBinaryColumn:
    """Test LargeBinary column handling in Workers (fixes GitHub issue #8).

    D1 stores binary data as BLOB. The D1LargeBinary type processor handles
    base64 decoding when reading data back from D1.
    """

    def test_largebinary_column_stores_and_retrieves(self, dev_server):
        """Test that LargeBinary columns work in Workers."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/largebinary-basic")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "largebinary_basic"
        assert data["success"] is True
        assert data["data_matches"] is True

    def test_largebinary_with_image_data(self, dev_server):
        """Test storing simulated image data in Workers."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/largebinary-image")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "largebinary_image"
        assert data["success"] is True
        assert data["has_png_header"] is True

    def test_largebinary_nullable(self, dev_server):
        """Test nullable LargeBinary columns in Workers."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/largebinary-nullable")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "largebinary_nullable"
        assert data["success"] is True
        assert data["null_is_none"] is True
        assert data["data_is_bytes"] is True


# MARK: - ON CONFLICT Advanced Tests


class TestOnConflictAdvanced:
    """Test advanced ON CONFLICT clause variations (GitHub issue #9).

    Note: Basic ON CONFLICT support was added in v0.3.0. These tests cover
    additional edge cases and usage patterns.
    """

    def test_on_conflict_do_nothing(self, dev_server):
        """Test INSERT ... ON CONFLICT DO NOTHING."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/on-conflict-do-nothing")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "on_conflict_do_nothing"
        assert data["success"] is True
        assert data["row_count"] == 1
        assert data["original_value_preserved"] is True

    def test_on_conflict_composite_key(self, dev_server):
        """Test ON CONFLICT with composite unique constraint."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/on-conflict-composite")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "on_conflict_composite"
        assert data["success"] is True
        assert data["value_updated"] is True

    def test_on_conflict_with_where(self, dev_server):
        """Test ON CONFLICT with WHERE clause."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/on-conflict-where")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "on_conflict_where"
        assert data["success"] is True
        assert data["is_verified"] is True


# MARK: - Single-Row Result Tests


class TestSingleRowResult:
    """Test that single-row query results are returned correctly.

    Regression tests for bug where single-row results end up in
    cursor.description instead of being returned by fetchall().
    """

    def test_single_row_fetchall_returns_data(self, dev_server):
        """Test single-row SELECT returns the row in fetchall()."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/single-row-result")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "single_row_result"
        assert data["success"] is True, (
            f"Single-row bug: row_count={data.get('row_count')}, "
            f"description_names={data.get('description_names')}, "
            f"expected_columns={data.get('expected_columns')}"
        )
        assert data["row_count"] == 1
        assert data["description_names"] == ["id", "name", "value"]

    def test_single_row_sqlalchemy(self, dev_server):
        """Test single-row result via SQLAlchemy engine."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/single-row-sqlalchemy")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "single_row_sqlalchemy"
        assert data["success"] is True, (
            f"Single-row SQLAlchemy bug: rows={data.get('rows')}, "
            f"columns={data.get('columns')}"
        )
        assert len(data["rows"]) == 1

    def test_multi_row_description_has_column_names(self, dev_server):
        """Test multi-row SELECT has correct column names in description."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/multi-row-result")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "multi_row_result"
        assert data["success"] is True
        assert data["row_count"] == 3
        assert data["description_names"] == ["id", "name", "value"]


# MARK: - Autoincrement Insert Tests (Issue #12)


class TestAutoincrementInsert:
    """Test that INTEGER PRIMARY KEY autoincrement works correctly.

    Verifies that inserting rows without specifying the primary key
    correctly auto-generates IDs and that cursor.lastrowid /
    result.inserted_primary_key return the generated values.
    """

    def test_lastrowid_via_cursor(self, dev_server):
        """Test cursor.lastrowid returns the auto-generated ID after INSERT."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/autoincrement-insert")

        assert response.status_code == 200
        data = response.json()

        assert data["test"] == "autoincrement_insert"
        assert data["success"] is True, (
            f"lastrowid failed: lastrowid_1={data.get('lastrowid_1')}, "
            f"lastrowid_2={data.get('lastrowid_2')}, "
            f"meta_1={data.get('meta_1')}"
        )
        assert data["lastrowid_1"] == 1
        assert data["lastrowid_2"] == 2

    def test_orm_session_autoincrement(self, dev_server):
        """Test ORM session.add() with autoincrement primary key.

        Reproduces the exact scenario from issue #12:
        session.add(Model(title="...")) without setting id.
        """
        port = dev_server
        response = requests.get(
            f"http://localhost:{port}/autoincrement-insert-sqlalchemy"
        )

        assert response.status_code == 200, (
            f"ORM autoincrement failed: {response.json()}"
        )
        data = response.json()

        assert data["test"] == "autoincrement_insert_sqlalchemy"
        assert data["success"] is True, (
            f"ORM autoincrement failed: entry_id={data.get('entry_id')}, "
            f"entry2_id={data.get('entry2_id')}, "
            f"error={data.get('error')}"
        )
        assert data["entry_id"] == 1
        assert data["entry2_id"] == 2

    def test_inserted_primary_key_via_sqlalchemy_core(self, dev_server):
        """Test result.inserted_primary_key returns auto-generated ID."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/autoincrement-lastrowid")

        assert response.status_code == 200, (
            f"inserted_primary_key failed: {response.json()}"
        )
        data = response.json()

        assert data["test"] == "autoincrement_lastrowid"
        assert data["success"] is True, (
            f"inserted_primary_key failed: "
            f"lastrowid_1={data.get('lastrowid_1')}, "
            f"lastrowid_2={data.get('lastrowid_2')}, "
            f"error={data.get('error')}"
        )
        assert data["lastrowid_1"] == 1
        assert data["lastrowid_2"] == 2


# MARK: = Date Column Tests (Issue #15)


class TestWorkerDateColumn:
    """Test Date column handling via Worker endpoints.

    These tests mirror the TestDateColumn tests in test_restapi_integration.py.
    """

    def test_date_insert_and_retrieve(self, dev_server):
        """Test Date column insert and retrieve."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/date-basic")

        assert response.status_code == 200, f"date_basic failed: {response.json()}"
        data = response.json()

        assert data["test"] == "date_basic"
        assert data["success"] is True, f"date_basic failed: error={data.get('error')}"
        assert data["birth_date_type"] == "date"

    def test_date_nullable(self, dev_server):
        """Test nullable Date columns handle NULL correctly."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/date-nullable")

        assert response.status_code == 200, f"date_nullable failed: {response.json()}"
        data = response.json()

        assert data["test"] == "date_nullable"
        assert data["success"] is True, (
            f"date_nullable failed: error={data.get('error')}"
        )
        assert data["with_date_is_date"] is True
        assert data["no_date_is_none"] is True

    def test_date_orm_session(self, dev_server):
        """Test Date via ORM session."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/date-orm")

        assert response.status_code == 200, f"date_orm failed: {response.json()}"
        data = response.json()

        assert data["test"] == "date_orm"
        assert data["success"] is True, f"date_orm failed: error={data.get('error')}"
        assert data["event_title"] == "Date Test Event"
        assert data["event_date_is_date"] is True


# MARK: - DateTime Column Tests (Issue #13)


class TestWorkerDateTimeColumn:
    """Test DateTime column handling via Worker endpoints.

    These tests mirror the TestDateTimeColumn tests in test_restapi_integration.py.
    """

    def test_datetime_insert_and_retrieve(self, dev_server):
        """Test DateTime column insert and retrieve with timezone-aware datetimes."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/datetime-basic")

        assert response.status_code == 200, f"datetime_basic failed: {response.json()}"
        data = response.json()

        assert data["test"] == "datetime_basic"
        assert data["success"] is True, (
            f"datetime_basic failed: error={data.get('error')}"
        )
        assert data["title"] == "Test"
        assert data["created_at_type"] == "datetime"

    def test_datetime_with_non_utc_timezone(self, dev_server):
        """Test DateTime with non-UTC timezone offset (exact scenario from issue)."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/datetime-non-utc")

        assert response.status_code == 200, (
            f"datetime_non_utc failed: {response.json()}"
        )
        data = response.json()

        assert data["test"] == "datetime_non_utc"
        assert data["success"] is True, (
            f"datetime_non_utc failed: error={data.get('error')}"
        )
        assert data["origin_type"] == "datetime"
        assert data["indexed_type"] == "datetime"

    def test_datetime_nullable(self, dev_server):
        """Test nullable DateTime columns handle NULL correctly."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/datetime-nullable")

        assert response.status_code == 200, (
            f"datetime_nullable failed: {response.json()}"
        )
        data = response.json()

        assert data["test"] == "datetime_nullable"
        assert data["success"] is True, (
            f"datetime_nullable failed: error={data.get('error')}"
        )
        assert data["published_has_datetime"] is True
        assert data["draft_is_none"] is True

    def test_datetime_orm_session(self, dev_server):
        """Test DateTime via ORM session (reproduces exact issue #13 scenario)."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/datetime-orm")

        assert response.status_code == 200, f"datetime_orm failed: {response.json()}"
        data = response.json()

        assert data["test"] == "datetime_orm"
        assert data["success"] is True, (
            f"datetime_orm failed: error={data.get('error')}"
        )
        assert data["entry_id"] == 1
        assert data["entry_title"] == "Issue 13 DateTime Test"
        assert data["origin_is_datetime"] is True
        assert data["indexed_is_datetime"] is True
        assert data["inserted_is_datetime"] is True


# MARK: - Time Column Tests (Issue #18)


class TestWorkerTimeColumn:
    """Test Time column handling via Worker endpoints.

    These tests mirror the TestTimeColumn tests in test_restapi_integration.py.
    """

    def test_time_insert_and_retrieve(self, dev_server):
        """Test Time column insert and retrieve."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/time-basic")

        assert response.status_code == 200, f"time_basic failed: {response.json()}"
        data = response.json()

        assert data["test"] == "time_basic"
        assert data["success"] is True, f"time_basic failed: error={data.get('error')}"
        assert data["event_time_type"] == "time"

    def test_time_nullable(self, dev_server):
        """Test nullable Time columns handle NULL correctly."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/time-nullable")

        assert response.status_code == 200, f"time_nullable failed: {response.json()}"
        data = response.json()

        assert data["test"] == "time_nullable"
        assert data["success"] is True, (
            f"time_nullable failed: error={data.get('error')}"
        )
        assert data["with_time_is_time"] is True
        assert data["no_time_is_none"] is True

    def test_time_orm_session(self, dev_server):
        """Test Time via ORM session."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/time-orm")

        assert response.status_code == 200, f"time_orm failed: {response.json()}"
        data = response.json()

        assert data["test"] == "time_orm"
        assert data["success"] is True, f"time_orm failed: error={data.get('error')}"
        assert data["entry_title"] == "Time Test Entry"


# MARK: - UUID Tests (GitHub issue #24)


class TestWorkerUUIDColumn:
    """Test UUID column handling via Worker endpoints."""

    def test_uuid_insert_and_retrieve(self, dev_server):
        """Test UUID column insert and retrieve."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/uuid-basic")

        assert response.status_code == 200, f"uuid_basic failed: {response.json()}"
        data = response.json()

        assert data["test"] == "uuid_basic"
        assert data["success"] is True, f"uuid_basic failed: error={data.get('error')}"
        assert data["uuid_type"] == "UUID"
        assert data["uuid_match"] is True

    def test_uuid_nullable(self, dev_server):
        """Test nullable UUID columns handle NULL correctly."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/uuid-nullable")

        assert response.status_code == 200, f"uuid_nullable failed: {response.json()}"
        data = response.json()

        assert data["test"] == "uuid_nullable"
        assert data["success"] is True, (
            f"uuid_nullable failed: error={data.get('error')}"
        )
        assert data["with_uuid_is_uuid"] is True
        assert data["no_uuid_is_none"] is True

    def test_uuid_as_primary_key(self, dev_server):
        """Test UUID used as primary key."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/uuid-pk")

        assert response.status_code == 200, f"uuid_pk failed: {response.json()}"
        data = response.json()

        assert data["test"] == "uuid_pk"
        assert data["success"] is True, f"uuid_pk failed: error={data.get('error')}"
        assert data["pk_is_uuid"] is True
        assert data["pk_match"] is True

    def test_uuid_orm_session(self, dev_server):
        """Test UUID via ORM session."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/uuid-orm")

        assert response.status_code == 200, f"uuid_orm failed: {response.json()}"
        data = response.json()

        assert data["test"] == "uuid_orm"
        assert data["success"] is True, f"uuid_orm failed: error={data.get('error')}"
        assert data["entry_title"] == "UUID ORM Test"
        assert data["uuid_is_uuid"] is True
        assert data["uuid_match"] is True


# MARK: - Enum Tests (GitHub issue #24)


class TestWorkerEnumColumn:
    """Test Enum column handling via Worker endpoints."""

    def test_enum_string_values(self, dev_server):
        """Test Enum with string values insert and retrieve."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/enum-basic")

        assert response.status_code == 200, f"enum_basic failed: {response.json()}"
        data = response.json()

        assert data["test"] == "enum_basic"
        assert data["success"] is True, f"enum_basic failed: error={data.get('error')}"
        assert data["status_value"] == "active"

    def test_enum_python_class(self, dev_server):
        """Test Enum with Python enum.Enum class."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/enum-python-class")

        assert response.status_code == 200, (
            f"enum_python_class failed: {response.json()}"
        )
        data = response.json()

        assert data["test"] == "enum_python_class"
        assert data["success"] is True, (
            f"enum_python_class failed: error={data.get('error')}"
        )
        assert data["status_is_enum"] is True
        assert data["status_value"] == "active"

    def test_enum_nullable(self, dev_server):
        """Test nullable Enum columns handle NULL correctly."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/enum-nullable")

        assert response.status_code == 200, f"enum_nullable failed: {response.json()}"
        data = response.json()

        assert data["test"] == "enum_nullable"
        assert data["success"] is True, (
            f"enum_nullable failed: error={data.get('error')}"
        )
        assert data["with_status_value"] == "active"
        assert data["no_status_is_none"] is True

    def test_enum_orm_session(self, dev_server):
        """Test Enum via ORM session."""
        port = dev_server
        response = requests.get(f"http://localhost:{port}/enum-orm")

        assert response.status_code == 200, f"enum_orm failed: {response.json()}"
        data = response.json()

        assert data["test"] == "enum_orm"
        assert data["success"] is True, f"enum_orm failed: error={data.get('error')}"
        assert data["entry_title"] == "Enum ORM Task"
        assert data["priority_is_enum"] is True
        assert data["priority_match"] is True


# MARK: - Parallel Query Tests (GitHub issue #20)


class TestParallelQueries:
    """Concurrency tests proving both connection types are non-blocking.

    Despite using pyodide.ffi.run_sync() internally, SyncWorkerConnection
    drives the JS event loop rather than truly blocking it. Both connection
    types show genuine speedup when queries are run via asyncio.gather().
    """

    def test_engine_queries_are_concurrent(self, dev_server):
        """create_engine_from_binding() is concurrent — gather gives real speedup.

        Both queries run a CPU-heavy recursive CTE (SUM of 1..500000).
        Parallel time should be < 80% of sequential time, confirming that
        run_sync() drives the JS event loop and does not block it.
        """
        port = dev_server
        response = requests.get(f"http://localhost:{port}/parallel-queries-engine")

        assert response.status_code == 200, (
            f"parallel_queries_engine failed: {response.json()}"
        )
        data = response.json()

        assert data["test"] == "parallel_queries_engine", data
        assert data["results_correct"] is True, f"query results wrong: {data}"
        assert data["is_concurrent"] is True, (
            f"expected concurrent behaviour but got no speedup: "
            f"sequential={data['sequential_time_s']}s, "
            f"parallel={data['parallel_time_s']}s "
            f"({data['n_queries']} queries)"
        )

    def test_worker_connection_queries_are_concurrent(self, dev_server):
        """WorkerConnection async is truly concurrent — gather gives real speedup.

        Both queries run the same CPU-heavy recursive CTE.
        Parallel time should be < 80% of sequential time, confirming that
        await cursor.execute_async() yields to the event loop and allows
        both D1 calls to overlap.
        """
        port = dev_server
        response = requests.get(f"http://localhost:{port}/parallel-queries-async")

        assert response.status_code == 200, (
            f"parallel_queries_async failed: {response.json()}"
        )
        data = response.json()

        assert data["test"] == "parallel_queries_async", data
        assert data["results_correct"] is True, f"query results wrong: {data}"
        assert data["is_concurrent"] is True, (
            f"expected concurrent behaviour but got no speedup: "
            f"sequential={data['sequential_time_s']}s, "
            f"parallel={data['parallel_time_s']}s "
            f"({data['n_queries']} queries)"
        )


# MARK: - Hyperdrive Tests (PostgreSQL via Hyperdrive binding)


class TestWorkerHyperdrive:
    """Test SQLAlchemy over a Hyperdrive binding inside a Worker.

    These run against the examples/workers-hyperdrive Worker, which uses the
    stock postgresql+pg8000 dialect rather than the D1 dialect. They require a
    live Hyperdrive origin, so they are gated behind TEST_HYPERDRIVE=1.
    """

    def test_hyperdrive_connection_health(self, hyperdrive_dev_server):
        """Test that the Worker can open a Hyperdrive connection and query."""
        port = hyperdrive_dev_server
        response = requests.get(f"http://localhost:{port}/health")

        assert response.status_code == 200, response.text
        data = response.json()

        assert data["test"] == "health"
        assert data["success"] is True, data

    def test_hyperdrive_engine_uses_pg8000_and_nullpool(self, hyperdrive_dev_server):
        """Test that the binding resolves to the sync pg8000 dialect."""
        port = hyperdrive_dev_server
        response = requests.get(f"http://localhost:{port}/driver")

        assert response.status_code == 200, response.text
        data = response.json()

        assert data["success"] is True, data
        assert data["drivername"] == "postgresql+pg8000", data
        assert data["poolclass"] == "NullPool", data

    def test_hyperdrive_select(self, hyperdrive_dev_server):
        """Test a SELECT through SQLAlchemy Core over Hyperdrive."""
        port = hyperdrive_dev_server
        response = requests.get(f"http://localhost:{port}/select")

        assert response.status_code == 200, response.text
        data = response.json()

        assert data["success"] is True, data
        assert len(data["rows"]) > 0, data
        assert "name" in data["rows"][0], data

    def test_hyperdrive_crud(self, hyperdrive_dev_server):
        """Test insert/update/delete round-trip over Hyperdrive."""
        port = hyperdrive_dev_server
        response = requests.get(f"http://localhost:{port}/crud")

        assert response.status_code == 200, response.text
        data = response.json()

        assert data["success"] is True, data
        assert data["inserted_name"] == "worker-crud", data
        assert data["updated_quantity"] == 42, data
        assert data["deleted"] is True, data

    def test_hyperdrive_reflection(self, hyperdrive_dev_server):
        """Test that table reflection works through Hyperdrive."""
        port = hyperdrive_dev_server
        response = requests.get(f"http://localhost:{port}/reflect")

        assert response.status_code == 200, response.text
        data = response.json()

        assert data["success"] is True, data
        assert data["columns"] == ["id", "name", "quantity"], data
        assert data["primary_key"] == ["id"], data

    def test_hyperdrive_concurrent_queries_are_serialized(self, hyperdrive_dev_server):
        """Test that overlapping queries complete correctly under the I/O lock.

        Synchronous driver calls cannot interleave on the Workers socket layer,
        so hyperdrive_connection() serializes them. Correct results from
        asyncio.gather() confirm the lock holds.
        """
        port = hyperdrive_dev_server
        response = requests.get(f"http://localhost:{port}/concurrent")

        assert response.status_code == 200, response.text
        data = response.json()

        assert data["success"] is True, data
        assert data["results"] == [1, 2, 3, 4, 5], data


# MARK: - Real D1 Cursor Result Regressions


@pytest.mark.parametrize("dev_server", [True], indirect=True)
class TestRemoteWorkerCursorResults:
    """Use the example's real D1 binding for sync, async and SQLAlchemy results."""

    @pytest.fixture(scope="class")
    def cursor_results(self, dev_server):
        response = requests.get(
            f"http://localhost:{dev_server}/cursor-results", timeout=120
        )
        assert response.status_code == 200, response.text
        return response.json()

    @pytest.mark.parametrize("mode", ["async", "sync", "engine"])
    def test_duplicate_columns_and_nulls(self, cursor_results, mode):
        results = cursor_results[mode]
        assert results[0] == {"columns": ["id", "id"], "rows": [[1, 7]]}
        assert results[1] == {
            "columns": ["id", "value", "id"],
            "rows": [[1, None, 7], [2, "x", 8]],
        }

    @pytest.mark.parametrize("mode", ["async", "sync", "engine"])
    def test_empty_commented_and_cte_queries(self, cursor_results, mode):
        for result in cursor_results[mode][2:5]:
            assert result == {"columns": ["x"], "rows": []}

    @pytest.mark.parametrize("mode", ["async", "sync", "engine"])
    def test_values_and_explain(self, cursor_results, mode):
        values, explain = cursor_results[mode][5:]
        assert values == {"columns": ["column1", "column2"], "rows": [[1, 2]]}
        assert explain["columns"][:3] == ["addr", "opcode", "p1"]
        assert explain["rows"]
        assert all(len(row) == len(explain["columns"]) for row in explain["rows"])

    @pytest.mark.parametrize("mode", ["async", "sync"])
    def test_mutation_metadata_and_single_execution(self, cursor_results, mode):
        assert cursor_results[f"{mode}_mutation"] == {
            "rowcount": 1,
            "lastrowid": 1,
            "count": 1,
            "deleted": 1,
        }
