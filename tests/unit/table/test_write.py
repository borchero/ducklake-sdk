import polars as pl
import polars.exceptions as plexc
import pytest
import sqlalchemy as sa
from polars.testing import assert_frame_equal

import ducklake as dl
import ducklake.exceptions as dlexc


def test_writing_null_parquet_fails_for_non_nullable_column(
    shared_ducklake: dl.Ducklake, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name, [dl.Column("x", dl.Int64(), nullable=False)]
    )
    lf = pl.LazyFrame({"x": [1, None, 3]})

    # Act & Assert
    with pytest.raises(plexc.SchemaError):
        table.sink_polars(lf)


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_writing_null_inline_fails_for_non_nullable_column(
    shared_ducklake: dl.Ducklake, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name, [dl.Column("x", dl.Int64(), nullable=False)]
    )
    df = pl.DataFrame({"x": [1, None, 3]})

    # Act
    with pytest.raises(dlexc.InvalidNullValueError) as exc_info:
        table.write_polars(df)

    # Assert
    assert "non-nullable column 'x'" in str(exc_info.value)


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_writing_null_inline_fails_for_non_nullable_struct_field(
    shared_ducklake: dl.Ducklake, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        [dl.Column("s", dl.Struct([dl.Column("x", dl.Int64(), nullable=False)]))],
    )
    df = pl.DataFrame({"s": [{"x": 1}, {"x": None}, {"x": 3}]})

    # Act
    with pytest.raises(dlexc.InvalidNullValueError) as exc_info:
        table.write_polars(df)

    # Assert
    assert "non-nullable column 'x'" in str(exc_info.value)


def test_updating_nullability_fails_with_null_value_parquet(
    shared_ducklake: dl.Ducklake, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    lf = pl.LazyFrame({"x": [1, None, 3]})
    table.sink_polars(lf)

    # Act & Assert
    with pytest.raises(dlexc.InvalidNullabilityChangeError):
        table.update_column_nullability("x", False)


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_updating_nullability_fails_with_null_value_inline(
    shared_ducklake: dl.Ducklake, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    df = pl.DataFrame({"x": [1, None, 3]})
    table.write_polars(df)

    # Act & Assert
    with pytest.raises(dlexc.InvalidNullabilityChangeError):
        table.update_column_nullability("x", False)


@pytest.mark.parametrize(
    ("values", "expected_bounds"),
    [
        pytest.param(["a\x00b", "c"], (None, "c"), id="min"),
        pytest.param(["a", "c\x00d"], ("a", None), id="max"),
        pytest.param(["a", "b\x00c", "d"], ("a", "d"), id="inner"),
    ],
)
@pytest.mark.parametrize(
    "inline",
    [
        pytest.param(False, id="parquet"),
        pytest.param(
            True,
            marks=pytest.mark.skip_config(
                catalog="mysql", reason="Data inlining is not yet supported for MySQL."
            ),
            id="inline",
        ),
    ],
)
def test_writing_string_with_nul_byte_omits_only_affected_bounds(
    ducklake: dl.Ducklake,
    catalog_engine: sa.Engine,
    values: list[str],
    expected_bounds: tuple[str | None, str | None],
    inline: bool,
) -> None:
    # Arrange
    table = ducklake.create_table("test", {"s": dl.Varchar()})
    df = pl.DataFrame({"s": values})

    # Act
    if inline:
        table.write_polars(df)
    else:
        table.sink_polars(df.lazy())

    # Assert
    with catalog_engine.connect() as connection:
        bounds = [
            tuple(row)
            for stats_table in ["ducklake_file_column_stats", "ducklake_table_column_stats"]
            for row in connection.execute(
                sa.text(f"SELECT min_value, max_value FROM {stats_table}")
            )
        ]
    assert set(bounds) == {expected_bounds}
    (nul_value,) = [value for value in values if "\x00" in value]
    assert_frame_equal(
        table.scan_polars().filter(pl.col("s") == nul_value).collect(),
        pl.DataFrame({"s": [nul_value]}),
    )


@pytest.mark.parametrize(
    "inline",
    [
        pytest.param(False, id="parquet"),
        pytest.param(
            True,
            marks=pytest.mark.skip_config(
                catalog="mysql", reason="Data inlining is not yet supported for MySQL."
            ),
            id="inline",
        ),
    ],
)
def test_writing_string_with_nul_byte_keeps_wider_table_bounds(
    ducklake: dl.Ducklake, catalog_engine: sa.Engine, inline: bool
) -> None:
    # Arrange
    table = ducklake.create_table("test", {"s": dl.Varchar()})
    table.sink_polars(pl.LazyFrame({"s": ["0", "z"]}))
    df = pl.DataFrame({"s": ["a\x00b", "c"]})

    # Act
    if inline:
        table.write_polars(df)
    else:
        table.sink_polars(df.lazy())

    # Assert
    with catalog_engine.connect() as connection:
        table_bounds = connection.execute(
            sa.text("SELECT min_value, max_value FROM ducklake_table_column_stats")
        ).one()
    assert tuple(table_bounds) == ("0", "z")
    assert_frame_equal(
        table.scan_polars().filter(pl.col("s") == "a\x00b").collect(),
        pl.DataFrame({"s": ["a\x00b"]}),
    )
