import pytest

from flashduck.utils import validate_sql_readonly


@pytest.mark.parametrize("sql", ["SELECT 1", "WITH a AS (SELECT 1) SELECT * FROM a", "select updated_at from t"])
def test_validate_sql_readonly_allows_select(sql):
    assert validate_sql_readonly(sql) is None


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM t",
        "SELECT 1; ATTACH 'x.db'",
        "COPY (SELECT 1) TO 'x.csv'",
        "SET enable_external_access = true",
        "INSTALL httpfs",
        "PRAGMA database_list; DROP TABLE t",
    ],
)
def test_validate_sql_readonly_rejects_writes(sql):
    with pytest.raises(ValueError):
        validate_sql_readonly(sql)
