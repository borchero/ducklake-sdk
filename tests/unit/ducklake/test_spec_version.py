import datetime as dt
import re
from collections.abc import Callable, Iterator

import polars as pl
import pytest
import sqlalchemy as sa
from polars.testing import assert_frame_equal

import ducklake as dl
import ducklake.exceptions as dlexc


@pytest.fixture()
def catalog_url_v10(catalog_url: str, storage_path: str) -> str:
    with dl.create(catalog_url, data_path=storage_path, _spec_version="1.0"):
        pass
    return catalog_url


@pytest.fixture()
def versioned_ducklake(
    request: pytest.FixtureRequest,
    catalog_url: str,
    storage_path: str,
) -> Iterator[dl.Ducklake]:
    with dl.create(catalog_url, data_path=storage_path, _spec_version=request.param) as ducklake:
        yield ducklake


# ------------------------------------------- VERSION ------------------------------------------- #


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
@pytest.mark.parametrize(("upgrade", "expected"), [(False, "1.0"), (True, "1.1")])
def test_connect_v10_catalog(
    catalog_url_v10: str, catalog_engine: sa.Engine, upgrade: bool, expected: str
) -> None:
    # Act
    with dl.connect(catalog_url_v10, upgrade=upgrade) as ducklake:
        table = ducklake.create_table("test", {"x": dl.Int64()})
        table.write_polars(pl.DataFrame({"x": [1, 2]}))
        data = table.read_polars()

    # Assert
    assert _catalog_version(catalog_engine) == expected
    assert_frame_equal(data, pl.DataFrame({"x": [1, 2]}))


def test_concurrent_upgrade_raises(catalog_url_v10: str) -> None:
    # Arrange
    with dl.connect(catalog_url_v10) as ducklake:
        dl.connect(catalog_url_v10, upgrade=True).disconnect()

        # Act & Assert
        with pytest.raises(
            dlexc.OutdatedVersionError, match="upgraded from version 1.0 to 1.1 by another"
        ):
            ducklake.create_table("test", {"x": dl.Int64()})


# --------------------------------------- RESERVED NAMES ---------------------------------------- #

_COLUMN_OPERATIONS: dict[str, Callable[[dl.Ducklake, dl.Table, str], object]] = {
    "create_table": lambda ducklake, _, name: ducklake.create_table("other", {name: dl.Int64()}),
    "add_column": lambda _, table, name: table.add_column(dl.Column(name, dl.Int64())),
    "rename_column": lambda _, table, name: table.rename_column("x", name),
}


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
@pytest.mark.parametrize(
    ("versioned_ducklake", "name"),
    [
        ("1.0", "row_id"),
        ("1.0", "BEGIN_SNAPSHOT"),
        ("1.0", "end_snapshot"),
        ("1.1", "_ducklake_row_id"),
        ("1.1", "_DuckLake_custom"),
    ],
    indirect=["versioned_ducklake"],
)
@pytest.mark.parametrize("operation", list(_COLUMN_OPERATIONS))
def test_reserved_column_name_raises(
    versioned_ducklake: dl.Ducklake, name: str, operation: str
) -> None:
    # Arrange
    table = versioned_ducklake.create_table("test", {"x": dl.Int64()})

    # Act & Assert
    with pytest.raises(ValueError, match="reserved for internal use"):
        _COLUMN_OPERATIONS[operation](versioned_ducklake, table, name)


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
@pytest.mark.parametrize(
    ("versioned_ducklake", "inlining_row_limit", "name"),
    [
        ("1.0", 10, "_ducklake_row_id"),
        ("1.0", 0, "row_id"),
        ("1.1", 10, "row_id"),
        ("1.1", 10, "begin_snapshot"),
    ],
    indirect=["versioned_ducklake"],
)
def test_unreserved_column_name_roundtrips(
    versioned_ducklake: dl.Ducklake, inlining_row_limit: int, name: str
) -> None:
    # Arrange
    versioned_ducklake.set_metadata(data_inlining_row_limit=inlining_row_limit)
    data = pl.DataFrame({"x": [1, 2], name: [3, 4]})

    # Act
    table = versioned_ducklake.create_table("test", {"x": dl.Int64(), name: dl.Int64()})
    table.write_polars(data)

    # Assert
    assert_frame_equal(table.read_polars().sort("x"), data)
    assert_frame_equal(table.scan_duckdb().pl().sort("x"), data)


# --------------------------------------- NESTED SCHEMAS ---------------------------------------- #


@pytest.mark.parametrize("versioned_ducklake", ["1.0"], indirect=True)
def test_nested_schema_requires_v11(versioned_ducklake: dl.Ducklake) -> None:
    # Arrange
    versioned_ducklake.create_schema("parent")

    # Act & Assert
    with pytest.raises(dlexc.OutdatedVersionError, match="nested schemas"):
        versioned_ducklake.create_schema("parent.child")


# ------------------------------------------ PARTITIONS ----------------------------------------- #


@pytest.mark.parametrize("versioned_ducklake", ["1.0"], indirect=True)
def test_epoch_partition_transform_requires_v11(versioned_ducklake: dl.Ducklake) -> None:
    # Act & Assert
    with pytest.raises(dlexc.OutdatedVersionError, match="epoch_day partition transform"):
        versioned_ducklake.create_table(
            "test", {"x": dl.Date()}, partition_by=dl.PartitionColumn("x", transform="epoch_day")
        )


# --------------------------------------------- TYPES ------------------------------------------- #

_TYPE_OPERATIONS: dict[str, Callable[[dl.Ducklake, dl.DataType], object]] = {
    "create_table": lambda ducklake, dtype: ducklake.create_table("test", {"x": dtype}),
    "add_column": lambda ducklake, dtype: ducklake.create_table(
        "test", {"y": dl.Int64()}
    ).add_column(dl.Column("x", dtype)),
}


@pytest.mark.parametrize("versioned_ducklake", ["1.0"], indirect=True)
@pytest.mark.parametrize("operation", list(_TYPE_OPERATIONS))
@pytest.mark.parametrize(
    ("dtype", "description"),
    [
        pytest.param(dl.Null(), "the null type", id="null"),
        pytest.param(dl.List(dl.Null()), "the list[null] type", id="null_list"),
        pytest.param(dl.Time("nanoseconds"), "the time_ns type", id="time_ns"),
        pytest.param(
            dl.Struct({"a": dl.TimestampTz("nanoseconds")}),
            "the struct[a: timestamptz_ns] type",
            id="timestamptz_ns_struct",
        ),
    ],
)
def test_type_requires_v11(
    versioned_ducklake: dl.Ducklake, operation: str, dtype: dl.DataType, description: str
) -> None:
    # Act & Assert
    with pytest.raises(dlexc.OutdatedVersionError, match=re.escape(description)):
        _TYPE_OPERATIONS[operation](versioned_ducklake, dtype)


_VIEW_COLUMN_TAG_OPERATIONS: dict[str, Callable[[dl.View], object]] = {
    "add": lambda view: view.add_column_tag("x", "comment", "value"),
    "remove": lambda view: view.remove_column_tag("x", "comment"),
}


@pytest.mark.parametrize("versioned_ducklake", ["1.0"], indirect=True)
@pytest.mark.parametrize("operation", list(_VIEW_COLUMN_TAG_OPERATIONS))
def test_view_column_tags_require_v11(versioned_ducklake: dl.Ducklake, operation: str) -> None:
    # Arrange
    versioned_ducklake.create_table("test", {"x": dl.Int64()})
    view = versioned_ducklake.create_view("v", "SELECT x FROM test")

    # Act & Assert
    with pytest.raises(dlexc.OutdatedVersionError, match="tags on view columns"):
        _VIEW_COLUMN_TAG_OPERATIONS[operation](view)


# -------------------------------------------- STATS -------------------------------------------- #


@pytest.mark.parametrize(
    ("versioned_ducklake", "expected"),
    [("1.0", None), ("1.1", 3)],
    indirect=["versioned_ducklake"],
)
def test_row_group_count(versioned_ducklake: dl.Ducklake, expected: int | None) -> None:
    # Arrange
    versioned_ducklake.set_metadata(data_inlining_row_limit=0)
    table = versioned_ducklake.create_table("test", {"x": dl.Int64()})
    table.set_metadata(parquet_row_group_size=4)

    # Act
    table.write_polars(pl.DataFrame({"x": range(10)}))

    # Assert
    (data_file,) = table.scan().data_files
    assert data_file.statistics.num_row_groups == expected


# ---------------------------------------- INLINED TYPES ---------------------------------------- #


@pytest.mark.skip_config(catalog="sqlite", reason="Native inlined types only exist on Postgres.")
@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_upgrade_converts_native_inlined_types(
    catalog_url_v10: str, catalog_engine: sa.Engine
) -> None:
    # Arrange
    data = pl.DataFrame(
        {
            "s": ["back\\slash 'é漢'", "", None],
            "j": ['{"a": "line\\nbreak"}', None, "[1]"],
            "d": [dt.date(2026, 3, 17), None, dt.date(1, 1, 1)],
            "ts": [dt.datetime(2026, 3, 17, 8, 25, 46, 123456), None, dt.datetime(2026, 1, 1)],
            "tz": [dt.datetime(2026, 3, 17, 8, 25, 46, tzinfo=dt.UTC), None, None],
            "ms": [dt.datetime(2026, 3, 17, 8, 25, 46, 123000), None, None],
            "u": [2**64 - 1, None, 0],
        },
        schema={
            "s": pl.String,
            "j": pl.Extension("arrow.json", pl.String, metadata=""),
            "d": pl.Date,
            "ts": pl.Datetime("us"),
            "tz": pl.Datetime("us", "UTC"),
            "ms": pl.Datetime("ms"),
            "u": pl.UInt64,
        },
    )
    with dl.connect(catalog_url_v10) as ducklake:
        table = ducklake.create_table(
            "test",
            {
                "s": dl.Varchar(),
                "j": dl.Json(),
                "d": dl.Date(),
                "ts": dl.Timestamp(),
                "tz": dl.TimestampTz(),
                "ms": dl.Timestamp("milliseconds"),
                "u": dl.UInt64(),
            },
        )
        table.write_polars(data)
    with catalog_engine.begin() as conn:
        # NOTE: DuckLake 0.3 created inlined data tables with the native types of their columns
        inlined_table = conn.execute(
            sa.text("SELECT table_name FROM ducklake_inlined_data_tables")
        ).scalar_one()
        conn.execute(
            sa.text(
                f"ALTER TABLE {inlined_table} "
                "ALTER COLUMN s TYPE VARCHAR USING convert_from(s, 'UTF8'), "
                "ALTER COLUMN j TYPE JSON USING convert_from(j, 'UTF8')::JSON, "
                "ALTER COLUMN d TYPE DATE USING d::DATE, "
                "ALTER COLUMN ts TYPE TIMESTAMP USING ts::TIMESTAMP, "
                "ALTER COLUMN tz TYPE TIMESTAMPTZ USING tz::TIMESTAMPTZ, "
                "ALTER COLUMN ms TYPE TIMESTAMP USING ms::TIMESTAMP, "
                "ALTER COLUMN u TYPE NUMERIC(20, 0) USING u::NUMERIC(20, 0)"
            )
        )

    # Act
    with dl.connect(catalog_url_v10, upgrade=True) as ducklake:
        result = ducklake.table("test").read_polars()

    # Assert
    assert_frame_equal(result, data, check_row_order=False)
    with catalog_engine.connect() as conn:
        stored_types = dict(
            conn.execute(
                sa.text(
                    "SELECT column_name, data_type FROM information_schema.columns "
                    "WHERE table_name = :table AND column_name IN ('s', 'j', 'd', 'ts', 'tz', 'ms', 'u')"
                ),
                {"table": inlined_table},
            ).all()
        )
    assert stored_types == {
        "s": "bytea",
        "j": "bytea",
        "d": "character varying",
        "ts": "character varying",
        "tz": "character varying",
        "ms": "character varying",
        "u": "character varying",
    }


# -------------------------------------------- UTILS -------------------------------------------- #


def _catalog_version(engine: sa.Engine) -> str:
    with engine.connect() as conn:
        return conn.execute(
            sa.text("SELECT value FROM ducklake_metadata WHERE key = 'version'")
        ).scalar_one()
