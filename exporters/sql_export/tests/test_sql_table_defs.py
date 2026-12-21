from datetime import datetime

import pytest
from sqlalchemy.dialects.mssql.base import MSDialect
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.engine import Dialect

from ..sql_table_defs import TZDateTime


@pytest.mark.parametrize(
    "dialect,value,expected",
    [
        (MSDialect(), "2020-01-01T00:00:00+01:00", "2020-01-01T00:00:00+01:00"),
        (MSDialect(), "1800-01-01T00:00:00+00:53:28", "1800-01-01T00:00:00+00:53"),
        (PGDialect(), "1800-01-01T00:00:00+00:53:28", "1800-01-01T00:00:00+00:53:28"),
    ],
)
def test_tz_datetime(dialect: Dialect, value: str, expected: str) -> None:
    actual = TZDateTime().process_bind_param(datetime.fromisoformat(value), dialect)
    assert actual is not None
    assert actual.isoformat() == expected
