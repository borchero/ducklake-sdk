from collections.abc import Callable
from typing import Any

import polars as pl
import pytest

import ducklake as dl
from ducklake.typedefs import _serialize_metadata_value

# ----------------------------------------- TABLE NAME ------------------------------------------ #


@pytest.mark.parametrize(
    ("schema", "name", "expected"),
    [
        ("main", "users", '"main"."users"'),
        ('"with space"', "name", '"with space"."name"'),
        ("schema", 'with"quote', '"schema"."with""quote"'),
        ('"with""quote"', 'and"quote', '"with""quote"."and""quote"'),
        ("parent.child", "name", '"parent"."child"."name"'),
        ('"with.dot"', "name", '"with.dot"."name"'),
    ],
)
def test_qualified_name_str(schema: str, name: str, expected: str) -> None:
    # Arrange
    table_name = dl.QualifiedName(schema, name)

    # Act
    actual = str(table_name)

    # Assert
    assert actual == expected


# ------------------------------------------- SCHEMA -------------------------------------------- #


def test_schema_from_mapping_equals_from_sequence() -> None:
    # Arrange
    from_mapping = dl.Schema({"x": dl.Int64(), "y": dl.Varchar()})
    from_sequence = dl.Schema([dl.Column("x", dl.Int64()), dl.Column("y", dl.Varchar())])

    # Act & Assert
    assert from_mapping == from_sequence


def test_schema_eq_non_schema() -> None:
    # Act & Assert
    assert dl.Schema({"x": dl.Int64()}) != "not a schema"


def test_schema_from_arrow() -> None:
    # Arrange
    polars_schema = pl.Schema(
        {"a": pl.Int64(), "b": pl.Struct({"x": pl.Float32(), "y": pl.Decimal(10, 5)})}
    )

    # Act
    schema = dl.Schema(polars_schema)

    # Assert
    assert schema.columns == [
        dl.Column("a", dl.Int64()),
        dl.Column("b", dl.Struct({"x": dl.Float32(), "y": dl.Decimal(10, 5)})),
    ]


@pytest.mark.parametrize("list_factory_name", ["list_", "large_list"])
def test_schema_from_arrow_renames_list_element(list_factory_name: str) -> None:
    # Arrange
    pa = pytest.importorskip("pyarrow")
    list_factory = getattr(pa, list_factory_name)
    arrow_schema = pa.schema({"values": list_factory(pa.field("item", pa.int64()))})

    # Act
    schema = dl.Schema(arrow_schema)

    # Assert
    assert schema.columns == [dl.Column("values", dl.List(dl.Int64()))]


def test_schema_from_polars_enum() -> None:
    # Arrange
    polars_schema = pl.Schema({"e": pl.Enum(["a", "b", "c"])})

    # Act
    schema = dl.Schema(polars_schema)

    # Assert
    # Enums are stored as varchars with a `comment` tag that carries the Polars metadata.
    assert len(schema.columns) == 1
    assert schema.columns[0].name == "e"
    assert schema.columns[0].data_type == dl.Varchar()
    assert "_PL_ENUM_VALUES2" in schema.columns[0].tags["comment"]


def test_schema_from_polars_categorical() -> None:
    # Arrange
    polars_schema = pl.Schema({"c": pl.Categorical()})

    # Act
    schema = dl.Schema(polars_schema)

    # Assert
    # Categoricals are stored as varchars with a `comment` tag that carries the Polars metadata.
    assert len(schema.columns) == 1
    assert schema.columns[0].name == "c"
    assert schema.columns[0].data_type == dl.Varchar()
    assert "_PL_CATEGORICAL2" in schema.columns[0].tags["comment"]


@pytest.mark.parametrize(
    "polars_schema",
    [
        pl.Schema({"e": pl.Enum(["a", "b", "c"])}),
        pl.Schema({"c": pl.Categorical()}),
        pl.Schema({"e": pl.List(pl.Enum(["a", "b", "c"]))}),
        pl.Schema({"e": pl.Enum(["x", "y"]), "c": pl.Categorical(), "n": pl.Int64()}),
    ],
)
def test_schema_polars_metadata_round_trip(polars_schema: pl.Schema) -> None:
    # Arrange
    schema = dl.Schema(polars_schema)

    # Act
    round_trip = pl.Schema(schema)

    # Assert
    assert round_trip == polars_schema


@pytest.mark.parametrize(
    "nested_type_factory",
    [
        lambda pa, dtype: pa.large_list(pa.field("element", dtype, metadata={"kind": "enum"})),
        lambda pa, dtype: pa.struct([pa.field("value", dtype, metadata={"kind": "enum"})]),
        lambda pa, dtype: pa.map_(pa.int64(), pa.field("value", dtype, metadata={"kind": "enum"})),
    ],
    ids=["list", "struct", "map"],
)
def test_schema_arrow_metadata_round_trip_for_nested_dictionary(
    nested_type_factory: Callable[[Any, Any], Any],
) -> None:
    # Arrange
    pa = pytest.importorskip("pyarrow")
    dictionary_type = pa.dictionary(pa.uint8(), pa.string())
    arrow_schema = pa.schema({"nested": nested_type_factory(pa, dictionary_type)})

    # Act
    round_trip = pa.schema(dl.Schema(arrow_schema))

    # Assert
    assert round_trip.equals(arrow_schema, check_metadata=True)


# ------------------------------------------- COLUMN -------------------------------------------- #


@pytest.mark.parametrize(
    "other",
    [
        dl.Column("y", dl.Int64()),
        dl.Column("x", dl.Varchar()),
        dl.Column("x", dl.Int64(), nullable=False),
        dl.Column("x", dl.Int64(), tags={"k": "v"}),
        dl.Column("x", dl.Int64(), initial_default=1),
        dl.Column("x", dl.Int64(), default_value=1),
        dl.Column("x", dl.Int64(), field_id=42),
    ],
)
def test_column_inequality(other: dl.Column) -> None:
    # Arrange
    base = dl.Column("x", dl.Int64())

    # Act & Assert
    assert base != other


def test_column_eq_non_column() -> None:
    # Act & Assert
    assert dl.Column("x", dl.Int64()) != "not a column"


# ------------------------------------------ DATA TYPES ----------------------------------------- #


def test_decimal_inequality() -> None:
    # Act & Assert
    assert dl.Decimal(10, 2) != dl.Decimal(10, 3)
    assert dl.Decimal(10, 2) != dl.Decimal(11, 2)
    assert dl.Decimal(10, 2) != dl.Int64()


def test_timestamp_inequality_by_precision() -> None:
    # Act & Assert
    assert dl.Timestamp("microseconds") != dl.Timestamp("milliseconds")
    assert dl.Timestamp() == dl.Timestamp("microseconds")


def test_list_inequality() -> None:
    # Act & Assert
    assert dl.List(dl.Int64()) != dl.List(dl.Varchar())
    assert dl.List(dl.Int64()) != dl.Int64()


def test_struct_inequality() -> None:
    # Act & Assert
    assert dl.Struct({"a": dl.Int64()}) != dl.Struct({"a": dl.Varchar()})
    assert dl.Struct({"a": dl.Int64()}) != dl.Struct({"b": dl.Int64()})


def test_map_inequality() -> None:
    # Act & Assert
    assert dl.Map(dl.Varchar(), dl.Int64()) != dl.Map(dl.Varchar(), dl.Varchar())
    assert dl.Map(dl.Varchar(), dl.Int64()) != dl.Map(dl.Int64(), dl.Int64())


# ----------------------------------------- COMPLEX TYPES --------------------------------------- #


def test_list_inner_column_must_be_named_element() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="List inner column must be named 'element'"):
        dl.List(dl.Column("not_element", dl.Int64()))


def test_list_accepts_correctly_named_inner_column() -> None:
    # Arrange
    inner = dl.Column("element", dl.Int64(), default_value=5)

    # Act
    list_type = dl.List(inner)

    # Assert
    assert list_type.inner is inner


def test_map_key_column_must_be_named_key() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="Map key column must be named 'key'"):
        dl.Map(dl.Column("not_key", dl.Varchar()), dl.Int64())


def test_map_value_column_must_be_named_value() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="Map value column must be named 'value'"):
        dl.Map(dl.Varchar(), dl.Column("not_value", dl.Int64()))


def test_map_accepts_correctly_named_columns() -> None:
    # Arrange
    key = dl.Column("key", dl.Varchar())
    value = dl.Column("value", dl.Int64())

    # Act
    map_type = dl.Map(key, value)

    # Assert
    assert map_type.key is key
    assert map_type.value is value


# ----------------------------------------- PARTITIONING ---------------------------------------- #


def test_partitioning_empty_raises() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="at least one column"):
        dl.Partitioning([])


def test_partitioning_from_string() -> None:
    # Act
    partitioning = dl.Partitioning("country")

    # Assert
    assert len(partitioning.columns) == 1
    assert partitioning.columns[0].name == "country"
    assert partitioning.columns[0].transform is None


def test_partitioning_from_partition_column() -> None:
    # Arrange
    column = dl.PartitionColumn("country")

    # Act
    partitioning = dl.Partitioning(column)

    # Assert
    assert partitioning.columns == [column]


def test_partitioning_from_string_sequence() -> None:
    # Act
    partitioning = dl.Partitioning(["country", "year"])

    # Assert
    assert [c.name for c in partitioning.columns] == ["country", "year"]
    assert all(c.transform is None for c in partitioning.columns)


@pytest.mark.parametrize("num_buckets", [0, -1])
def test_partition_column_bucket_requires_positive_num_buckets(num_buckets: int) -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="`num_buckets` to be a positive integer"):
        dl.PartitionColumn("user_id", transform="bucket", num_buckets=num_buckets)


# ------------------------------------------- SORT INFO ----------------------------------------- #


@pytest.mark.parametrize(
    ("columns", "expected"),
    [
        ("x", ["x"]),
        (["x", "y"], ["x", "y"]),
        (dl.SortColumn("x"), ["x"]),
    ],
)
def test_sort_info_columns(columns: str | list[str] | dl.SortColumn, expected: list[str]) -> None:
    # Act
    sort_info = dl.SortInfo(columns)

    # Assert
    assert [column.expression for column in sort_info.columns] == expected
    assert all(
        column.direction == "ascending" and column.null_order == "nulls_last"
        for column in sort_info.columns
    )


def test_sort_info_empty_raises() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="at least one column"):
        dl.SortInfo([])


# ---------------------------------- _serialize_metadata_value ---------------------------------- #


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (True, "true"),
        (False, "false"),
        (42, "42"),
        (3.14, "3.14"),
        ("hello", "hello"),
        (None, None),
    ],
)
def test_serialize_metadata_value(value: Any, expected: str | None) -> None:  # noqa: ANN401
    # Act
    actual = _serialize_metadata_value(value)

    # Assert
    assert actual == expected
