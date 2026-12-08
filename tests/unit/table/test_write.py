from typing import Any

import polars as pl
import polars.exceptions as plexc
import pytest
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
    ("column", "dtype", "values"),
    [
        pytest.param(
            dl.Column("xs", dl.List(dl.Column("element", dl.Varchar(), nullable=False))),
            pl.List(pl.String),
            [["a", "b"], [], None, ["c"]],
            id="list",
        ),
        pytest.param(
            dl.Column(
                "xs",
                dl.List(
                    dl.Column(
                        "element", dl.List(dl.Column("element", dl.Varchar(), nullable=False))
                    )
                ),
            ),
            pl.List(pl.List(pl.String)),
            [[["a"], []], [], None],
            id="nested-list",
        ),
        pytest.param(
            dl.Column(
                "xs",
                dl.List(dl.Struct([dl.Column("x", dl.Int64(), nullable=False)])),
            ),
            pl.List(pl.Struct({"x": pl.Int64})),
            [[{"x": 1}], [], None],
            id="list-of-struct",
        ),
        pytest.param(
            dl.Column(
                "xs",
                dl.Struct(
                    [
                        dl.Column(
                            "ys",
                            dl.List(dl.Column("element", dl.Varchar(), nullable=False)),
                            nullable=False,
                        )
                    ]
                ),
                nullable=False,
            ),
            pl.Struct({"ys": pl.List(pl.String)}),
            [{"ys": ["a"]}, {"ys": []}],
            id="struct-of-list",
        ),
    ],
)
def test_sink_polars_accepts_empty_and_null_lists_for_non_nullable_children(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    column: dl.Column,
    dtype: pl.DataType,
    values: list[Any],
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, [column])
    df = pl.DataFrame({"xs": values}, schema={"xs": dtype})

    # Act
    table.sink_polars(df.lazy())

    # Assert
    assert_frame_equal(table.read_polars(), df)


def test_sink_polars_fails_for_null_element_of_non_nullable_list_element(
    shared_ducklake: dl.Ducklake, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        [dl.Column("xs", dl.List(dl.Column("element", dl.Varchar(), nullable=False)))],
    )
    lf = pl.LazyFrame({"xs": [["a"], ["b", None]]}, schema={"xs": pl.List(pl.String)})

    # Act & Assert
    with pytest.raises(plexc.SchemaError):
        table.sink_polars(lf)
