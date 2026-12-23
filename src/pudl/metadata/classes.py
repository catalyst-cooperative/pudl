"""Metadata data classes."""

import copy
import datetime as dt
import re
import sys
import warnings
from collections.abc import Callable, Iterable
from functools import cached_property, lru_cache
from hashlib import sha1
from importlib.metadata import version as _get_version
from pathlib import Path
from typing import Annotated, Any, Literal, Self, TypeVar, get_args

import duckdb
import duckdb.sqltypes
import frictionless
import geopandas as gpd  # noqa: ICN002
import jinja2
import numpy as np
import pandas as pd
import pandera.pandas as pr_pandas
import pandera.polars as pr_polars
import polars as pl
import pyarrow as pa
import pydantic
import sqlalchemy as sa
from pandas._libs.missing import NAType
from pandera.constants import CHECK_OUTPUT_KEY
from pandera.errors import SchemaError, SchemaErrorReason
from pydantic import (
    AfterValidator,
    AnyHttpUrl,
    BaseModel,
    ConfigDict,
    DirectoryPath,
    EmailStr,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    StringConstraints,
    ValidationInfo,
    field_serializer,
    field_validator,
    model_validator,
)

import pudl.logging_helpers
from pudl.metadata import descriptions
from pudl.metadata.codes import CODE_METADATA
from pudl.metadata.constants import (
    CONTRIBUTORS,
    LICENSES,
)
from pudl.metadata.dtypes import (
    CONSTRAINT_DTYPES,
    FIELD_DTYPES_DUCKDB,
    FIELD_DTYPES_PANDAS,
    FIELD_DTYPES_POLARS,
    FIELD_DTYPES_PYARROW,
    FIELD_DTYPES_SQLALCHEMY,
    FIELD_DTYPES_SQLITE,
    PERIODS,
    PandasDtype,
)
from pudl.metadata.fields import (
    FIELD_METADATA,
    FIELD_METADATA_BY_NAMESPACE,
    FIELD_METADATA_BY_RESOURCE,
)
from pudl.metadata.helpers import (
    expand_periodic_column_names,
    format_errors,
    groupby_aggregate,
    most_and_more_frequent,
    split_period,
)
from pudl.metadata.resources import FOREIGN_KEYS, RESOURCE_METADATA
from pudl.metadata.sources import SOURCES
from pudl.metadata.units import unit_registry_to_frictionless
from pudl.workspace.datastore import Datastore, ZenodoDoi
from pudl.workspace.setup import PudlPaths

logger = pudl.logging_helpers.get_logger(__name__)

# The 'schema' field in Resource shadows BaseModel.schema() (deprecated in Pydantic v2).
# This is intentional to mirror the Frictionless Data standard and avoid the need to
# define an inconvenient alias.
warnings.filterwarnings(
    action="ignore",
    message=r'Field name "schema" in "Resource" shadows an attribute in parent',
    category=UserWarning,
)

# ---- Helpers ---- #


def _unique(*args: Iterable) -> list:
    """Return a list of all unique values, in order of first appearance.

    Args:
        args: Iterables of values.

    Examples:
        >>> _unique([0, 2], (2, 1))
        [0, 2, 1]
        >>> _unique([{'x': 0, 'y': 1}, {'y': 1, 'x': 0}], [{'z': 2}])
        [{'x': 0, 'y': 1}, {'z': 2}]
    """
    values = []
    for parent in args:
        for child in parent:
            if child not in values:
                values.append(child)
    return values


def _format_for_sql(x: Any, identifier: bool = False) -> str:  # noqa: C901
    """Format value for use in raw SQL(ite).

    Args:
        x: Value to format.
        identifier: Whether ``x`` represents an identifier
            (e.g. table, column) name.

    Examples:
        >>> _format_for_sql('table_name', identifier=True)
        '"table_name"'
        >>> _format_for_sql('any string')
        "'any string'"
        >>> _format_for_sql("Single's quote")
        "'Single''s quote'"
        >>> _format_for_sql(None)
        'null'
        >>> _format_for_sql(1)
        '1'
        >>> _format_for_sql(True)
        'True'
        >>> _format_for_sql(False)
        'False'
        >>> _format_for_sql(re.compile("^[^']*$"))
        "'^[^'']*$'"
        >>> _format_for_sql(dt.date(2020, 1, 2))
        "'2020-01-02'"
        >>> _format_for_sql(dt.datetime(2020, 1, 2, 3, 4, 5, 6))
        "'2020-01-02 03:04:05'"
    """
    if identifier:
        if isinstance(x, str):
            # Table and column names are escaped with double quotes (")
            return f'"{x}"'
        raise ValueError("Identifier must be a string")
    if x is None:
        return "null"
    if isinstance(x, int | float):
        # NOTE: nan and (-)inf are TEXT in sqlite but numeric in postgresSQL
        return str(x)
    if x is True:
        return "TRUE"
    if x is False:
        return "FALSE"
    if isinstance(x, re.Pattern):
        x = x.pattern
    elif isinstance(x, dt.datetime):
        # Check datetime.datetime first, since also datetime.date
        x = x.strftime("%Y-%m-%d %H:%M:%S")
    elif isinstance(x, dt.date):
        x = x.strftime("%Y-%m-%d")
    if not isinstance(x, str):
        raise ValueError(f"Cannot format type {type(x)} for SQL")
    # Single quotes (') are escaped by doubling them ('')
    x = x.replace("'", "''")
    return f"'{x}'"


def _get_jinja_environment(template_dir: DirectoryPath | None = None):
    if template_dir:
        path = template_dir / "templates"
    else:
        path = Path(__file__).parent.resolve() / "templates"
    environment = jinja2.Environment(
        loader=jinja2.FileSystemLoader(path),
        autoescape=True,
    )
    return environment


# ---- Class attribute types ---- #

# NOTE: Using regex=r"^\S(.*\S)*$" to fail on whitespace is too slow
String = Annotated[
    str, StringConstraints(min_length=1, strict=True, pattern=r"^\S+(\s+\S+)*$")
]
"""Non-empty :class:`str` with no trailing or leading whitespace."""

SnakeCase = Annotated[
    str,
    StringConstraints(
        min_length=1, strict=True, pattern=r"^[a-z_][a-z0-9_]*(_[a-z0-9]+)*$"
    ),
]
"""Snake-case variable name :class:`str` (e.g. 'pudl', 'entity_eia860')."""

PositiveInt = Annotated[int, pydantic.Field(ge=0, strict=True)]
"""Positive :class:`int`."""

PositiveFloat = Annotated[float, pydantic.Field(ge=0, strict=True)]
"""Positive :class:`float`."""


T = TypeVar("T")
StrictList = Annotated[list[T], pydantic.Field(min_length=1)]


"""Non-empty :class:`list`.

Allows :class:`list`, :class:`tuple`, :class:`set`, :class:`frozenset`,
:class:`collections.deque`, or generators and casts to a :class:`list`.
"""


FieldNamespace = Literal[
    "censusdp1tract",
    "eia",
    "eiaaeo",
    "eiaapi",
    "epacems",
    "epamats",
    "ferc",
    "ferc1",
    "ferc714",
    "ferceqr",
    "glue",
    "gridpathratoolkit",
    "ppe",
    "pudl",
    "nrelatb",
    "vcerare",
    "phmsagas",
    "sec",
    "rus",
]
"""Canonical field namespace identifiers used by PUDL resources."""

FIELD_NAMESPACES: tuple[FieldNamespace, ...] = get_args(FieldNamespace)
"""All valid PUDL field namespace identifiers."""

EtlGroup = Literal[
    "censusdp1tract",
    "eia176",
    "eia191",
    "eia860",
    "eia861",
    "eia861_disabled",
    "eia923",
    "eia930",
    "eiaaeo",
    "entity_eia",
    "epacems",
    "epamats",
    "entity_ferc",
    "ferc1",
    "ferc1_disabled",
    "ferc714",
    "ferceqr",
    "glue",
    "gridpathratoolkit",
    "outputs",
    "static_ferc1",
    "static_eia",
    "static_eia_disabled",
    "eiaapi",
    "state_demand",
    "static_pudl",
    "service_territories",
    "nrelatb",
    "vcerare",
    "phmsagas",
    "sec10k",
    "rus7",
    "static_rus",
    "rus12",
]
"""Canonical ETL group identifiers used by PUDL resources."""

ETL_GROUPS: tuple[EtlGroup, ...] = get_args(EtlGroup)
"""All valid PUDL ETL group identifiers."""


# ---- Class attribute validators ---- #


def _check_unique(value: list | None = None) -> list | None:
    """Check that input list has unique values."""
    if value:
        for i in range(len(value)):
            if value[i] in value[:i]:
                raise ValueError(f"contains duplicate {value[i]}")
    return value


def _sort_deterministically(value: list | None = None) -> list | None:
    """Sort an enum constraint's values into a deterministic order."""
    if value:
        return sorted(value)
    return value


########################################################################################
# PUDL Metadata Classes
########################################################################################
class PudlMeta(BaseModel):
    """A base model that configures some options for PUDL metadata classes."""

    model_config = ConfigDict(
        extra="forbid",
        validate_default=True,
        validate_assignment=True,
    )


class FieldConstraints(PudlMeta):
    """Field constraints (`resource.schema.fields[...].constraints`).

    See https://specs.frictionlessdata.io/table-schema/#constraints.
    """

    required: StrictBool = False
    unique: StrictBool = False
    min_length: PositiveInt | None = None
    max_length: PositiveInt | None = None
    minimum: StrictInt | StrictFloat | dt.date | dt.datetime | None = None
    maximum: StrictInt | StrictFloat | dt.date | dt.datetime | None = None
    pattern: re.Pattern | None = None
    enum: (
        Annotated[
            StrictList[String],
            AfterValidator(_check_unique),
            AfterValidator(_sort_deterministically),
        ]
        | None
    ) = None

    def requires_content_validation(self) -> bool:
        """Whether checking these constraints requires reading actual field values.

        Every constraint field is assumed to require a content read (true of all
        constraint types to date), so this checks all of ``model_fields`` rather
        than a hand-maintained list — a newly added constraint field is covered
        automatically instead of being silently skipped.
        """
        cls = type(self)
        defaults = cls()
        return any(
            getattr(self, name) != getattr(defaults, name) for name in cls.model_fields
        )

    @field_validator("max_length")
    @classmethod
    def _check_max_length(cls, value, info: ValidationInfo):
        minimum, maximum = info.data.get("min_length"), value
        if minimum is not None and maximum is not None:
            if type(minimum) is not type(maximum):
                raise ValueError("must be same type as min_length")
            if maximum < minimum:
                raise ValueError("must be greater or equal to min_length")
        return value

    @field_validator("maximum")
    @classmethod
    def _check_max(cls, value, info: ValidationInfo):
        minimum, maximum = info.data.get("minimum"), value
        if minimum is not None and maximum is not None:
            if type(minimum) is not type(maximum):
                raise ValueError("must be same type as minimum")
            if maximum < minimum:
                raise ValueError("must be greater or equal to minimum")
        return value

    def to_pandera_checks(self, use_pandas_backend: bool) -> list[pr_polars.Check]:
        """Convert these constraints to pandera Column checks."""
        checks = []
        pandera_module = pr_pandas if use_pandas_backend else pr_polars
        if self.min_length is not None:
            checks.append(pandera_module.Check.str_length(min_value=self.min_length))
        if self.max_length is not None:
            checks.append(pandera_module.Check.str_length(max_value=self.max_length))
        if self.minimum is not None:
            checks.append(pandera_module.Check.ge(self.minimum))
        if self.maximum is not None:
            checks.append(pandera_module.Check.le(self.maximum))
        if self.pattern is not None:
            checks.append(pandera_module.Check.str_matches(self.pattern))
        if self.enum:
            checks.append(pandera_module.Check.isin(self.enum))

        return checks


class FieldHarvest(PudlMeta):
    """Field harvest parameters (`resource.schema.fields[...].harvest`)."""

    # NOTE: Callables with defaults must use pydantic.Field() to not bind to self
    aggregate: Callable[[pd.Series], pd.Series] = pydantic.Field(
        default=lambda x: most_and_more_frequent(x, min_frequency=0.7)
    )
    """Computes a single value from all field values in a group."""

    tolerance: PositiveFloat = 0.0
    """Fraction of invalid groups above which result is considered invalid."""


class Encoder(PudlMeta):
    """A class that allows us to standardize reported categorical codes.

    Often the original data we are integrating uses short codes to indicate a
    categorical value, like ``ST`` in place of "steam turbine" or ``LIG`` in place of
    "lignite coal". Many of these coded fields contain non-standard codes due to
    data-entry errors. The codes have also evolved over the years.

    In order to allow easy comparison of records across all years and tables, we define
    a standard set of codes, a mapping from non-standard codes to standard codes (where
    possible), and a set of known but unfixable codes which will be ignored and replaced
    with NA values. These definitions can be found in :mod:`pudl.metadata.codes` and we
    refer to these as coding tables.

    In our metadata structures, each coding table is defined just like any other DB
    table, with the addition of an associated ``Encoder`` object defining the standard,
    fixable, and ignored codes.

    In addition, a :class:`Package` class that has been instantiated using the
    :meth:`Package.from_resource_ids` method will associate an ``Encoder`` object with any
    column that has a foreign key constraint referring to a coding table (This
    column-level encoder is same as the encoder associated with the referenced table).
    This ``Encoder`` can be used to standardize the codes found within the column.

    :class:`Field` and :class:`Resource` objects have ``encode()`` methods that will
    use the column-level encoders to recode the original values, either for a single
    column or for all coded columns within a Resource, given either a corresponding
    :class:`pandas.Series` or :class:`pandas.DataFrame` containing actual values.

    If any unrecognized values are encountered, an exception will be raised, alerting
    us that a new code has been identified, and needs to be classified as fixable or
    to be ignored.
    """

    df: pd.DataFrame
    """A table associating short codes with long descriptions and other information.

    Each coding table contains at least a ``code`` column containing the standard codes
    and a ``description`` column with a human readable explanation of what the code
    stands for. Additional metadata pertaining to the codes and their categories may
    also appear in this dataframe, which will be loaded into the PUDL DB as a static
    table. The ``code`` column is a natural primary key and must contain no duplicate
    values.
    """

    ignored_codes: list[StrictInt | str] = []
    """A list of non-standard codes which appear in the data, and will be set to NA.

    These codes may be the result of data entry errors, and we are unable to map them to
    the appropriate canonical code. They are discarded from the raw input data.
    """

    code_fixes: dict[StrictInt | String, StrictInt | String] = {}
    """A dictionary mapping non-standard codes to canonical, standardized codes.

    The intended meanings of some non-standard codes are clear, and therefore they can
    be mapped to the standardized, canonical codes with confidence. Sometimes these are
    the result of data entry errors or changes in the standard codes over time.
    """

    name: String | None = None
    """The name of the code."""

    # Required to allow DataFrame
    model_config = ConfigDict(arbitrary_types_allowed=True)

    @field_validator("df")
    @classmethod
    def _df_is_encoding_table(cls, df: pd.DataFrame):
        """Verify that the coding table provides both codes and descriptions."""
        errors = []
        if "code" not in df.columns or "description" not in df.columns:
            errors.append(
                "Encoding tables must contain both 'code' & 'description' columns."
            )
        if len(df.code) != len(df.code.unique()):
            dupes = df[df.duplicated("code")].code.to_list()
            errors.append(f"Duplicate codes {dupes} found in coding table")
        if errors:
            raise ValueError(format_errors(*errors, pydantic=True))
        return df

    @field_validator("ignored_codes")
    @classmethod
    def _good_and_ignored_codes_are_disjoint(cls, ignored_codes, info: ValidationInfo):
        """Check that there's no overlap between good and ignored codes."""
        if "df" not in info.data:
            return ignored_codes
        errors = []
        overlap = set(info.data["df"]["code"]).intersection(ignored_codes)
        if overlap:
            errors.append(f"Overlap found between good and ignored codes: {overlap}.")
        if errors:
            raise ValueError(format_errors(*errors, pydantic=True))
        return ignored_codes

    @field_validator("code_fixes")
    @classmethod
    def _good_and_fixable_codes_are_disjoint(cls, code_fixes, info: ValidationInfo):
        """Check that there's no overlap between the good and fixable codes."""
        if "df" not in info.data:
            return code_fixes
        errors = []
        overlap = set(info.data["df"]["code"]).intersection(code_fixes)
        if overlap:
            errors.append(f"Overlap found between good and fixable codes: {overlap}")
        if errors:
            raise ValueError(format_errors(*errors, pydantic=True))
        return code_fixes

    @field_validator("code_fixes")
    @classmethod
    def _fixable_and_ignored_codes_are_disjoint(cls, code_fixes, info: ValidationInfo):
        """Check that there's no overlap between the ignored and fixable codes."""
        if "ignored_codes" not in info.data:
            return code_fixes
        errors = []
        overlap = set(code_fixes).intersection(info.data["ignored_codes"])
        if overlap:
            errors.append(f"Overlap found between fixable and ignored codes: {overlap}")
        if errors:
            raise ValueError(format_errors(*errors, pydantic=True))
        return code_fixes

    @field_validator("code_fixes")
    @classmethod
    def _check_fixed_codes_are_good_codes(cls, code_fixes, info: ValidationInfo):
        """Check that every fixed code is also one of the good codes."""
        if "df" not in info.data:
            return code_fixes
        errors = []
        bad_codes = set(code_fixes.values()).difference(info.data["df"]["code"])
        if bad_codes:
            errors.append(
                f"Some fixed codes aren't in the list of good codes: {bad_codes}"
            )
        if errors:
            raise ValueError(format_errors(*errors, pydantic=True))
        return code_fixes

    @property
    def code_map(self) -> dict[str, str | NAType]:
        """A mapping of all known codes to their standardized values, or NA."""
        code_map = {code: code for code in self.df["code"]}
        code_map.update(self.code_fixes)
        code_map.update(dict.fromkeys(self.ignored_codes, pd.NA))
        return code_map

    def encode(
        self,
        col: pd.Series,
        dtype: PandasDtype | None = None,
    ) -> pd.Series:
        """Apply the stored code mapping to an input Series."""
        # Every value in the Series should appear in the map. If that's not the
        # case we want to hear about it so we don't wipe out data unknowingly.
        if col.name is not None:
            logger.info(f"Encoding {col.name}")
        unknown_codes = set(col.dropna()).difference(self.code_map)
        if unknown_codes:
            raise ValueError(
                f"Found unknown codes while encoding {col.name}: {unknown_codes=}\n"
                f"Expected: {self.code_map}\n"
                f"Distribution: {col.value_counts()}"
            )
        col = col.map(self.code_map)
        if dtype:
            # pandas' astype() overloads only cover Literal dtype strings.
            col = col.astype(dtype)  # type: ignore[no-matching-overload]

        return col

    @staticmethod
    def dict_from_id(x: str) -> dict:
        """Look up the encoder by coding table name in the metadata."""
        return copy.deepcopy(RESOURCE_METADATA[x]).get("encoder", None)

    @classmethod
    def from_id(cls, x: str) -> Encoder:
        """Construct an Encoder based on ``Resource.name`` of a coding table."""
        return cls(**cls.dict_from_id(x))

    @classmethod
    def from_code_id(cls, x: str) -> Encoder:
        """Construct an Encoder by looking up name of coding table in codes metadata."""
        return cls(**copy.deepcopy(CODE_METADATA[x]), name=x)

    def to_rst(
        self, top_dir: DirectoryPath, csv_subdir: DirectoryPath, is_header: StrictBool
    ) -> String:
        """Output dataframe to a csv for use in jinja template.

        Then output to an RST file.
        """
        self.df.to_csv(Path(top_dir) / csv_subdir / f"{self.name}.csv", index=False)
        template = _get_jinja_environment(top_dir).get_template(
            "codemetadata.rst.jinja"
        )
        assert self.name is not None, "Cannot render an Encoder without a name."
        rendered = template.render(
            Encoder=self,
            # just get the resolved resource summary & drop all the other sections of the description
            description=find_resource(self.name).description.partition("\n\n")[0],
            csv_filepath=(Path("/") / csv_subdir / f"{self.name}.csv"),
            is_header=is_header,
        )
        return rendered

    def generate_encodable_data(self: Self, size: int = 10) -> pd.Series:
        """Produce a series of data which can be encoded by this encoder.

        Selects values randomly from valid, ignored, and fixable codes.
        """
        rng = np.random.default_rng()

        return pd.Series(
            rng.choice(
                list(self.df["code"])
                + list(self.ignored_codes)
                + list(self.code_fixes),
                size=size,
            )
        )


class Field(PudlMeta):
    """Field (`resource.schema.fields[...]`).

    See https://specs.frictionlessdata.io/table-schema/#field-descriptors.

    Examples:
        >>> field = Field(name='x', type='string', description='X', constraints={'enum': ['x', 'y']})
        >>> field.to_pandas_dtype()
        CategoricalDtype(categories=['x', 'y'], ordered=False, categories_dtype=str)
        >>> field.to_sql()
        Column('x', Enum('x', 'y'), CheckConstraint(...), table=None, comment='X')
        >>> field = Field.from_id('utility_id_eia')
        >>> field.name
        'utility_id_eia'
    """

    name: SnakeCase
    # Shadows built-in type.
    type: Literal[
        "string", "number", "integer", "boolean", "date", "datetime", "year", "geometry"
    ]
    title: String | None = None
    # Alias required to avoid shadowing Python built-in format()
    format_: Literal["default"] = pydantic.Field(alias="format", default="default")
    description: String
    unit: String | None = None
    constraints: FieldConstraints = FieldConstraints()
    harvest: FieldHarvest = FieldHarvest()
    encoder: Encoder | None = None

    @field_validator("constraints")
    @classmethod
    def _check_constraints(cls, value, info: ValidationInfo):  # noqa: C901
        if "type" not in info.data:
            return value
        dtype = info.data["type"]
        errors = []
        for key in ("min_length", "max_length", "pattern"):
            if getattr(value, key) is not None and dtype != "string":
                errors.append(f"{key} not supported by {dtype} field")
        for key in ("minimum", "maximum"):
            x = getattr(value, key)
            if x is not None:
                if dtype in ("string", "boolean"):
                    errors.append(f"{key} not supported by {dtype} field")
                elif not isinstance(x, CONSTRAINT_DTYPES[dtype]):
                    errors.append(f"{key} not {dtype}")
        if value.enum:
            for x in value.enum:
                if not isinstance(x, CONSTRAINT_DTYPES[dtype]):
                    errors.append(f"enum value {x} not {dtype}")
        if errors:
            raise ValueError(format_errors(*errors, pydantic=True))
        return value

    @field_validator("encoder")
    @classmethod
    def _check_encoder(cls, value, info: ValidationInfo):
        if "type" not in info.data or value is None:
            return value
        errors = []
        dtype = info.data["type"]
        if dtype not in ["string", "integer"]:
            errors.append(
                f"Encoding only supported for string and integer fields, found {dtype}"
            )
        if errors:
            raise ValueError(format_errors(*errors, pydantic=True))
        return value

    @staticmethod
    def dict_from_id(x: str) -> dict:
        """Construct dictionary from PUDL identifier (`Field.name`)."""
        return {"name": x, **copy.deepcopy(FIELD_METADATA[x])}

    @classmethod
    def from_id(cls, x: str) -> Field:
        """Construct from PUDL identifier (`Field.name`)."""
        return cls(**cls.dict_from_id(x))

    def to_duckdb_dtype(
        self, conn: duckdb.DuckDBPyConnection
    ) -> duckdb.sqltypes.DuckDBPyType:
        """Return duckdb data type."""
        if self.constraints.enum:
            quoted_enum = [f"'{val}'" for val in self.constraints.enum]
            conn.execute(
                f"CREATE TYPE {self.name}_type as ENUM ({','.join(quoted_enum)})"
            )
            return conn.dtype(f"{self.name}_type")
        return FIELD_DTYPES_DUCKDB[self.type]

    def to_polars_dtype(self) -> pl.DataType:
        """Return polars data type.

        Enum-constrained string fields are stored as unconstrained
        :class:`pl.Categorical` rather than :class:`pl.Enum`. Polars embeds a fixed,
        ordered category list from an ``Enum`` column directly in the Parquet field
        metadata, which permanently pins the physical dtype: any later attempt to scan
        that file with a different schema or even slightly different ``Enum`` fails
        instead of being coerced. ``Categorical`` round-trips through Parquet fine.
        """
        if self.constraints.enum:
            return pl.Categorical()
        return FIELD_DTYPES_POLARS[self.type]

    def to_pandas_dtype(self) -> PandasDtype:
        """Return Pandas data type."""
        if self.constraints.enum:
            return pd.CategoricalDtype(self.constraints.enum)
        return FIELD_DTYPES_PANDAS[self.type]

    def to_sqlite_dtype(self) -> sa.types.TypeEngine | type[sa.types.TypeEngine]:  # noqa: A003
        """Return SQLAlchemy data type."""
        if self.constraints.enum:
            return sa.Enum(*self.constraints.enum)
        return FIELD_DTYPES_SQLITE[self.type]

    def to_pyarrow_dtype(self) -> pa.DataType:
        """Return PyArrow data type."""
        if self.constraints.enum:
            return pa.dictionary(pa.int32(), pa.string(), ordered=False)
        return FIELD_DTYPES_PYARROW[self.type]

    def to_pyarrow(self) -> pa.Field:
        """Return a PyArrow Field appropriate to the field."""
        return pa.field(
            name=self.name,
            type=self.to_pyarrow_dtype(),
            nullable=(not self.constraints.required),
            metadata={"description": self.description},
        )

    def to_sql(
        self,
        dialect: Literal["sqlite", "duckdb"] = "sqlite",
        check_types: bool = True,
        check_values: bool = True,
        enum_type_basename: str | None = None,
    ) -> sa.Column:
        """Return equivalent SQL column for the given dialect.

        Args:
            dialect: SQL dialect to generate the column for.
            check_types: passed through to :meth:`_to_sql_sqlite`.
            check_values: passed through to :meth:`_to_sql_sqlite`/
                :meth:`_to_sql_duckdb`.
            enum_type_basename: passed through to :meth:`_to_sql_duckdb`.
        """
        if dialect == "sqlite":
            return self._to_sql_sqlite(
                check_types=check_types, check_values=check_values
            )
        if dialect == "duckdb":
            return self._to_sql_duckdb(
                check_values=check_values, enum_type_basename=enum_type_basename
            )
        raise NotImplementedError(f"Dialect {dialect} is not supported")

    def _to_sql_sqlite(  # noqa: C901
        self,
        check_types: bool = True,
        check_values: bool = True,
    ) -> sa.Column:
        """Return equivalent SQL column for the SQLite dialect."""
        checks = []
        name = _format_for_sql(self.name, identifier=True)
        if check_types:
            # Required with TYPEOF since TYPEOF(NULL) = 'null'
            prefix = "" if self.constraints.required else f"{name} IS NULL OR "
            # Field type
            if self.type == "string":
                checks.append(f"{prefix}TYPEOF({name}) = 'text'")
            elif self.type in ("integer", "year"):
                checks.append(f"{prefix}TYPEOF({name}) = 'integer'")
            elif self.type == "number":
                checks.append(f"{prefix}TYPEOF({name}) = 'real'")
            elif self.type == "boolean":
                # Just IN (0, 1) accepts floats equal to 0, 1 (0.0, 1.0)
                checks.append(
                    f"{prefix}(TYPEOF({name}) = 'integer' AND {name} IN (0, 1))"
                )
            elif self.type == "date":
                checks.append(f"{name} IS DATE({name})")
            elif self.type == "datetime":
                # A plain `{name} IS DATETIME({name})` can't validate a
                # microsecond-precision string: SQLite's own DATETIME()
                # function only round-trips whole-second precision (even its
                # 'subsec' modifier only adds milliseconds), so it would
                # reject every value written at the microsecond resolution
                # used everywhere else in PUDL. Instead, validate the
                # YYYY-MM-DD HH:MM:SS portion for real calendar/time
                # correctness via DATETIME(), and separately validate the
                # fractional-seconds suffix is present and exactly six
                # digits via GLOB -- SQLite's GLOB has no `{n}`-style
                # repetition syntax, so the six-digit pattern is built here
                # rather than spelled out character by character in the SQL
                # string itself. NULL propagates through IS/AND/GLOB to a
                # NULL check result, which SQLite (like standard SQL) treats
                # as satisfying the constraint, so nullable columns still
                # accept NULL.
                microseconds_pattern = "[0-9]" * 6
                checks.append(
                    f"(SUBSTR({name}, 1, 19) IS DATETIME(SUBSTR({name}, 1, 19))) "
                    f"AND ({name} GLOB SUBSTR({name}, 1, 19) "
                    f"|| '.{microseconds_pattern}')"
                )
        if check_values:
            # Field constraints
            if self.constraints.min_length is not None:
                checks.append(f"LENGTH({name}) >= {self.constraints.min_length}")
            if self.constraints.max_length is not None:
                checks.append(f"LENGTH({name}) <= {self.constraints.max_length}")
            if self.constraints.minimum is not None:
                minimum = _format_for_sql(self.constraints.minimum)
                checks.append(f"{name} >= {minimum}")
            if self.constraints.maximum is not None:
                maximum = _format_for_sql(self.constraints.maximum)
                checks.append(f"{name} <= {maximum}")
            if self.constraints.pattern:
                pattern = _format_for_sql(self.constraints.pattern)
                # Need to escape colons in regex to avoid this issue:
                # https://github.com/sqlalchemy/sqlalchemy/discussions/12498
                checks.append(f"{name} REGEXP {pattern.replace(':', r'\:')}")
            if self.constraints.enum:
                enum = [_format_for_sql(x) for x in self.constraints.enum]
                checks.append(f"{name} IN ({', '.join(enum)})")
        return sa.Column(
            self.name,
            self.to_sqlite_dtype(),
            *[
                sa.CheckConstraint(
                    check,
                    name=sha1(check.encode("utf-8")).hexdigest()[:8],  # noqa: S324
                )
                for check in checks
            ],
            nullable=not self.constraints.required,
            unique=self.constraints.unique,
            comment=self.description,
        )

    def _to_sql_duckdb(
        self, check_values: bool = True, enum_type_basename: str | None = None
    ) -> sa.Column:
        """Return equivalent SQL column for the DuckDB dialect.

        Unlike :meth:`_to_sql_sqlite`, there is no ``check_types`` block here at
        all: DuckDB is statically typed, so a column declared e.g. ``BIGINT``
        structurally can't hold a string value. The ``TYPEOF``/``DATETIME``/``GLOB``
        checks built for SQLite exist specifically to compensate for SQLite's
        dynamic typing, and have no analog under DuckDB's native column types.

        Args:
            check_values: whether to emit CHECK constraints for value-level
                constraints (min/max length, min/max, pattern).
            enum_type_basename: name to use in place of :attr:`name` when
                constructing this column's DuckDB ``ENUM`` type name, if it has an
                ``enum`` constraint. DuckDB shares a named ``ENUM`` type across every
                column that references it by name -- required for a foreign key
                between two ``ENUM`` typed columns, since DuckDB compares FK columns
                by nominal type, so a FK column and the coding table's own PK column
                it references (which have different field names) need to pass the
                same basename here. Defaults to :attr:`name` when not given,
                preserving default behavior for enum fields with no such
                relationship.
        """
        checks = []
        name = _format_for_sql(self.name, identifier=True)
        if check_values:
            if self.constraints.min_length is not None:
                checks.append(f"LENGTH({name}) >= {self.constraints.min_length}")
            if self.constraints.max_length is not None:
                checks.append(f"LENGTH({name}) <= {self.constraints.max_length}")
            if self.constraints.minimum is not None:
                minimum = _format_for_sql(self.constraints.minimum)
                checks.append(f"{name} >= {minimum}")
            if self.constraints.maximum is not None:
                maximum = _format_for_sql(self.constraints.maximum)
                checks.append(f"{name} <= {maximum}")
            if self.constraints.pattern:
                pattern = _format_for_sql(self.constraints.pattern)
                # DuckDB has no bare REGEXP keyword/operator (unlike SQLite);
                # regexp_full_match() is the equivalent it actually supports.
                checks.append(
                    f"regexp_full_match({name}, {pattern.replace(':', r'\:')})"
                )
        if self.constraints.enum:
            # Named ENUM types are shared across every table/column that requests the
            # same name (see the module-level note above) -- but the same field *name*
            # is reused across resources with different, resource- specific enum value
            # sets (e.g. "plant_type" means something different, with different allowed
            # values, in different tables; see FIELD_METADATA_BY_RESOURCE). Naming the
            # dtype after the field alone would silently share one table's enum values
            # with another's column of the same name, causing conflicts. Suffixing with
            # a hash of the value set keeps genuinely identical enums sharing one dtype
            # while giving each distinct value set its own. The hash is order-stable
            # without an explicit sort() here because FieldConstraints.enum always comes
            # back sorted -- see its _sort_deterministically validator.
            enum_hash = sha1(  # noqa: S324
                repr(self.constraints.enum).encode("utf-8")
            ).hexdigest()[:8]
            basename = enum_type_basename or self.name
            dtype = sa.Enum(*self.constraints.enum, name=f"{basename}_{enum_hash}_enum")
        else:
            dtype = FIELD_DTYPES_SQLALCHEMY[self.type]
        return sa.Column(
            self.name,
            dtype,
            *[
                sa.CheckConstraint(
                    check,
                    name=sha1(check.encode("utf-8")).hexdigest()[:8],  # noqa: S324
                )
                for check in checks
            ],
            nullable=not self.constraints.required,
            unique=self.constraints.unique,
            comment=self.description,
            # Prevents SQLAlchemy's postgres-derived DDL compiler (which
            # duckdb-engine's dialect is built on) from upgrading an Integer
            # primary-key column to SERIAL -- DuckDB has no such keyword. Set
            # unconditionally since Field.to_sql() doesn't know here whether this
            # column will end up part of the table's primary key (that's decided
            # later, in Resource.to_sql()); harmless on non-PK columns.
            autoincrement=False,
        )

    def encode(  # noqa: A003
        self, col: pd.Series, dtype: PandasDtype | None = None
    ) -> pd.Series:
        """Recode the Field if it has an associated encoder."""
        return self.encoder.encode(col, dtype=dtype) if self.encoder else col

    def to_frictionless(self) -> frictionless.Field:  # noqa: C901
        """Convert to a Frictionless Field.

        Builds a typed frictionless Field via ``Field.from_descriptor()`` so that the
        ``type`` (and any non-default constraints) appear in the serialised descriptor.
        PUDL's ``geometry`` type has no frictionless equivalent and falls back to
        ``"string"`` with a custom ``"geometry_format": "wkt"`` annotation.
        """
        # frictionless 5.x has no geometry type; the nearest equivalent is geojson but
        # PUDL stores geometry as WKT, so fall back to string with an annotation.
        field_type = "string" if self.type == "geometry" else self.type
        descriptor: dict = {
            "name": self.name,
            "type": field_type,
            "description": self.description,
        }
        if self.title:
            descriptor["title"] = self.title
        if self.unit:
            descriptor["unit"] = self.unit
        if self.type == "geometry":
            descriptor["geometry_format"] = "wkt"
        # Serialise non-default constraints (frictionless uses camelCase keys).
        constraints: dict = {}
        c = self.constraints
        if c.required:
            constraints["required"] = True
        if c.unique:
            constraints["unique"] = True
        if c.minimum is not None:
            val = c.minimum
            constraints["minimum"] = (
                val.isoformat() if hasattr(val, "isoformat") else val
            )
        if c.maximum is not None:
            val = c.maximum
            constraints["maximum"] = (
                val.isoformat() if hasattr(val, "isoformat") else val
            )
        if c.min_length is not None:
            constraints["minLength"] = c.min_length
        if c.max_length is not None:
            constraints["maxLength"] = c.max_length
        if c.pattern is not None:
            constraints["pattern"] = c.pattern.pattern
        if c.enum is not None:
            constraints["enum"] = list(c.enum)
        if constraints:
            descriptor["constraints"] = constraints
        return frictionless.Field.from_descriptor(descriptor)

    def to_pandera_column(
        self, use_pandas_backend: bool
    ) -> pr_polars.Column | pr_pandas.Column:
        """Encode this field def as a Pandera column."""
        constraints = self.constraints
        checks = constraints.to_pandera_checks(use_pandas_backend)
        column_options: dict[str, Any] = {
            "checks": checks,
            "nullable": not constraints.required,
            "unique": constraints.unique,
        }
        # For enum fields the physical dtype is unconstrained Categorical/"category"
        # (see Field.to_polars_dtype / Field.to_pandas_dtype); the enum value
        # constraint itself is enforced by the `checks` (Check.isin) above, not by
        # the declared column dtype.
        if use_pandas_backend:
            if constraints.enum:
                return pr_pandas.Column("category", **column_options)
            if self.type == "geometry":
                return pr_pandas.Column(gpd.array.GeometryDtype(), **column_options)
            return pr_pandas.Column(FIELD_DTYPES_PANDAS[self.type], **column_options)
        if constraints.enum:
            return pr_polars.Column(pl.Categorical(), **column_options)
        return pr_polars.Column(FIELD_DTYPES_POLARS[self.type], **column_options)


# ---- Classes: Resource ---- #


class ForeignKeyReference(PudlMeta):
    """Foreign key reference (`resource.schema.foreign_keys[...].reference`).

    See https://specs.frictionlessdata.io/table-schema/#foreign-keys.
    """

    resource: SnakeCase
    fields: Annotated[StrictList[SnakeCase], AfterValidator(_check_unique)]


class ForeignKey(PudlMeta):
    """Foreign key (`resource.schema.foreign_keys[...]`).

    See https://specs.frictionlessdata.io/table-schema/#foreign-keys.
    """

    fields: Annotated[StrictList[SnakeCase], AfterValidator(_check_unique)]
    reference: ForeignKeyReference

    @field_validator("reference")
    @classmethod
    def _check_fields_equal_length(cls, value, info: ValidationInfo):
        if "fields" in info.data and len(value.fields) != len(info.data["fields"]):
            raise ValueError("fields and reference.fields are not equal length")
        return value

    def is_simple(self) -> bool:
        """Indicate whether the FK relationship contains a single column."""
        return len(self.fields) == 1

    def to_sql(self) -> sa.ForeignKeyConstraint:
        """Return equivalent SQL Foreign Key."""
        return sa.ForeignKeyConstraint(
            self.fields,
            [f"{self.reference.resource}.{field}" for field in self.reference.fields],
        )

    def to_frictionless(self) -> dict:
        """Convert to a frictionless foreign key descriptor dict."""
        return {
            "fields": list(self.fields),
            "reference": {
                "resource": self.reference.resource,
                "fields": list(self.reference.fields),
            },
        }


class Schema(PudlMeta):
    """Table schema (`resource.schema`).

    See https://specs.frictionlessdata.io/table-schema.
    """

    fields: StrictList[Field]
    missing_values: list[StrictStr] = [""]
    primary_key: list[SnakeCase] = []
    foreign_keys: list[ForeignKey] = []
    pk_check_chunk_field: SnakeCase | None = None
    """Primary-key column to chunk primary-key uniqueness checks by, if any.

    A date/datetime column is always chunked by calendar year; any other column is
    chunked by exact distinct value. See ``Resource._chunk_filters``.
    """

    _check_unique = field_validator("missing_values", "primary_key", "foreign_keys")(
        _check_unique
    )

    @field_validator("fields")
    @classmethod
    def _check_field_names_unique(cls, fields: list[Field]):
        _check_unique([f.name for f in fields])
        return fields

    @field_validator("pk_check_chunk_field")
    @classmethod
    def _check_pk_check_chunk_field_in_primary_key(
        cls, pk_check_chunk_field, info: ValidationInfo
    ):
        """Verify that pk_check_chunk_field, if set, is part of the primary key."""
        pk = info.data.get("primary_key")
        if (
            pk_check_chunk_field is not None
            and pk is not None
            and pk_check_chunk_field not in pk
        ):
            raise ValueError(
                f"{pk_check_chunk_field!r} was given as the pk_check_chunk_field, but "
                f"it isn't part of this schema's primary key ({pk!r}). Chunking is "
                "only exact when the chunk column is part of the primary key."
            )
        return pk_check_chunk_field

    @field_validator("primary_key")
    @classmethod
    def _check_primary_key_in_fields(cls, pk, info: ValidationInfo):
        """Verify that all primary key elements also appear in the schema fields."""
        if pk is not None and "fields" in info.data:
            missing = []
            names = [f.name for f in info.data["fields"]]
            for name in pk:
                if name in names:
                    # Flag primary key fields as required
                    field = info.data["fields"][names.index(name)]
                    field.constraints.required = True
                else:
                    missing.append(name)
            if missing:
                raise ValueError(f"names {missing} missing from fields")
        return pk

    @model_validator(mode="after")
    def _check_foreign_key_in_fields(self: Self):
        """Verify that all foreign key elements also appear in the schema fields."""
        if self.foreign_keys:
            schema_field_names = [field.name for field in self.fields]
            for fk in self.foreign_keys:
                missing_field_names = set(fk.fields).difference(schema_field_names)
                if missing_field_names:
                    raise ValueError(
                        f"Foreign key fields {missing_field_names} not found in schema."
                    )
        return self

    def to_pandera(self: Self) -> pr_polars.DataFrameSchema | pr_pandas.DataFrameSchema:
        """Turn PUDL Schema into Pandera schema, so dagster can understand it."""
        # 2024-02-09: pr.Check doesn't have interop with Pydantic type system
        # yet, so we encode as Callable, then cast.
        use_pandas_backend = any(field.type == "geometry" for field in self.fields)
        pandera_module = pr_pandas if use_pandas_backend else pr_polars

        return pandera_module.DataFrameSchema(
            {
                field.name: field.to_pandera_column(use_pandas_backend)
                for field in self.fields
            },
            unique=self.primary_key,
            # Columns not declared in the schema are errors, not silently written.
            strict=True,
        )


class License(PudlMeta):
    """Data license (`package|resource.licenses[...]`).

    See https://specs.frictionlessdata.io/data-package/#licenses.
    """

    name: String
    title: String
    path: AnyHttpUrl

    @staticmethod
    def dict_from_id(x: str) -> dict:
        """Construct dictionary from PUDL identifier."""
        return copy.deepcopy(LICENSES[x])

    @classmethod
    def from_id(cls, x: str) -> License:
        """Construct from PUDL identifier."""
        return cls(**cls.dict_from_id(x))


class Contributor(PudlMeta):
    """Data contributor (`package.contributors[...]`).

    See https://specs.frictionlessdata.io/data-package/#contributors.
    """

    title: String
    path: AnyHttpUrl | None = None
    email: EmailStr | None = None
    roles: list[
        Literal["author", "contributor", "maintainer", "publisher", "wrangler"]
    ] = ["contributor"]
    zenodo_role: Literal[
        "contact person",
        "data collector",
        "data curator",
        "data manager",
        "distributor",
        "editor",
        "hosting institution",
        "other",
        "producer",
        "project leader",
        "project member",
        "registration agency",
        "registration authority",
        "related person",
        "researcher",
        "rights holder",
        "sponsor",
        "supervisor",
        "work package leader",
    ] = "project member"
    organization: String | None = None
    orcid: String | None = None
    name: String | None = None

    @staticmethod
    def dict_from_id(x: str) -> dict:
        """Construct dictionary from PUDL identifier."""
        return copy.deepcopy(CONTRIBUTORS[x])

    @classmethod
    def from_id(cls, x: str) -> Contributor:
        """Construct from PUDL identifier."""
        return cls(**cls.dict_from_id(x))

    def __hash__(self):
        """Implements simple hash method.

        Allows use of ``set()`` on a list of Contributor
        """
        return hash(str(self))


class DataSource(PudlMeta):
    """A data source that has been integrated into PUDL.

    This metadata is used for:

    * Generating PUDL documentation.
    * Annotating long-term archives of the raw input data on Zenodo.
    * Defining what data partitions can be processed using PUDL.

    It can also be used to populate the "source" fields of frictionless
    data packages and data resources (`package|resource.sources[...]`).

    See https://specs.frictionlessdata.io/data-package/#sources.
    """

    name: SnakeCase
    title: String
    description: String
    keywords: list[str] = []
    path: AnyHttpUrl
    contributors: list[Contributor] = pydantic.Field(min_length=1)
    license_raw: License
    license_pudl: License
    concept_doi: ZenodoDoi | None = None
    working_partitions: dict[SnakeCase, Any] = {}
    source_file_dict: dict[SnakeCase, Any] = {}
    # agency: Agency  # needs to be defined
    email: EmailStr | None = None

    def get_resource_ids(self) -> list[str]:
        """Compile list of resource IDs associated with this data source."""
        resources = RESOURCE_METADATA

        return sorted(
            name
            for name, value in resources.items()
            if value.get("etl_group") == self.name
        )

    def get_temporal_partitions(self) -> list:
        """Return a list of temporal partitions encoding the time span covered by the data source."""
        partitions = self.working_partitions
        for key in ["years", "half_years", "year_quarters", "year_months"]:
            if key in partitions:
                return partitions[key]
        return []

    def get_temporal_coverage(self, partitions: dict | None = None) -> str:
        """Return a string describing the time span covered by the data source."""
        if partitions is None:
            partitions = self.working_partitions
        if "years" in partitions:
            temporal_coverage = f"{min(partitions['years'])}-{max(partitions['years'])}"
        elif "half_years" in partitions:
            temporal_coverage = (
                f"{min(partitions['half_years'])}-{max(partitions['half_years'])}"
            )
        elif "year_quarters" in partitions:
            temporal_coverage = (
                f"{min(partitions['year_quarters'])}-{max(partitions['year_quarters'])}"
            )
        elif "year_month" in partitions:
            temporal_coverage = f"through {partitions['year_month']}"
        else:
            temporal_coverage = ""
        return temporal_coverage

    def add_datastore_metadata(self, datastore: Datastore | None = None) -> None:
        """Get source file metadata from the datastore."""
        if datastore is None:
            datastore = Datastore(local_cache_path=PudlPaths().pudl_input)
        dp_desc = datastore.get_datapackage_descriptor(self.name)
        self.source_file_dict["download_size"] = dp_desc.get_download_size()

    def to_rst(
        self,
        docs_dir: DirectoryPath,
        source_resources: list[Resource],
        extra_resources: list[Resource],
        output_path: str | None = None,
        datastore: Datastore | None = None,
    ) -> None:
        """Output a representation of the data source in RST for documentation."""
        self.add_datastore_metadata(datastore=datastore)
        template = _get_jinja_environment(docs_dir).get_template(
            f"{self.name}_child.rst.jinja"
        )
        data_source_dir = docs_dir / "data_sources"
        download_paths = [
            path.relative_to(data_source_dir)
            for path in (
                list((data_source_dir / self.name).glob("*.pdf"))
                + list((data_source_dir / self.name).glob("*.html"))
            )
            if path.is_file()
        ]
        # If PHMSA, also include .txt files in documentation
        if self.name == "phmsagas":
            download_paths += [
                path.relative_to(data_source_dir)
                for path in (list((data_source_dir / self.name).glob("*.txt")))
                if path.is_file()
            ]
        download_paths = sorted(download_paths)
        rendered = template.render(
            source=self,
            source_resources=source_resources,
            extra_resources=extra_resources,
            download_paths=download_paths,
        )
        if output_path:
            Path(output_path).write_text(rendered)
        else:
            sys.stdout.write(rendered)

    def to_frictionless(self) -> dict:
        """Serialize to a frictionless data source descriptor.

        The frictionless spec defines ``title``, ``path``, and ``email`` as
        standard source fields.  PUDL-specific fields (``name``,
        ``description``, ``keywords``, ``concept_doi``, ``license_raw``,
        ``license_pudl``, ``contributors``) are included as extensions and
        are preserved by the frictionless library.
        """
        source: dict = {"name": self.name}
        if self.title:
            source["title"] = self.title
        if self.path:
            source["path"] = str(self.path)
        if self.email:
            source["email"] = self.email
        if self.description:
            source["description"] = self.description
        if self.keywords:
            source["keywords"] = list(self.keywords)
        if self.concept_doi:
            source["concept_doi"] = f"https://doi.org/{self.concept_doi}"
        source["license_raw"] = self.license_raw.model_dump(
            mode="json", exclude_none=True
        )
        source["license_pudl"] = self.license_pudl.model_dump(
            mode="json", exclude_none=True
        )
        if self.contributors:
            source["contributors"] = [
                c.model_dump(mode="json", exclude_none=True) for c in self.contributors
            ]
        return source

    @staticmethod
    def dict_from_id(x: str, sources: dict[str, Any]) -> dict:
        """Look up the source by source name in the metadata."""
        return {"name": x, **copy.deepcopy(sources[x])}

    @classmethod
    def from_id(cls, x: str, sources: dict[str, Any] = SOURCES) -> DataSource:
        """Construct Source by source name in the metadata."""
        return cls(**cls.dict_from_id(x, sources=sources))


class ResourceHarvest(PudlMeta):
    """Resource harvest parameters (`resource.harvest`)."""

    harvest: StrictBool = False
    """Whether to harvest from dataframes based on field names.

    If ``False``, the dataframe with the same name is used and the process is limited to
    dropping unwanted fields.
    """

    tolerance: PositiveFloat = 0.0
    """Fraction of invalid fields above which result is considered invalid."""


class PudlResourceDescriptor(PudlMeta):
    """The form we expect the RESOURCE_METADATA elements to take.

    This differs from :class:`Resource` and :class:`Schema`, etc., in that we represent
    many complex types (:class:`Field`, :class:`DataSource`, etc.) with string IDs that
    we then turn into instances of those types with lookups. We also use
    ``foreign_key_rules`` to generate the actual ``foreign_key`` relationships that are
    represented in a :class:`Schema`.

    This is all very useful in that we can describe the resources more concisely!

    TODO: In the future, we could convert from a :class:`PudlResourceDescriptor` to
    various standard formats, such as a Frictionless resource or a :mod:`pandera`
    schema. This would require some of the logic currently in :class:`Resource` to move
    into this class.
    """

    class PudlSchemaDescriptor(PudlMeta):
        """Container to hold the schema shape."""

        class PudlForeignKeyRules(PudlMeta):
            """Container to describe what foreign key rules look like."""

            field_id_lists: list[list[str]] = pydantic.Field(alias="fields", default=[])
            exclude_ids: list[str] = pydantic.Field(alias="exclude", default=[])

        field_ids: list[str] = pydantic.Field(alias="fields", default=[])
        primary_key_ids: list[str] = pydantic.Field(alias="primary_key", default=[])
        foreign_key_rules: PudlForeignKeyRules = PudlForeignKeyRules()
        pk_check_chunk_field: SnakeCase | None = None

    class PudlCodeMetadata(PudlMeta):
        """Describes a bunch of codes."""

        class CodeDataFrame(pr_pandas.DataFrameModel):
            """The DataFrame we use to represent code/label/description associations."""

            # TODO (daz) 2024-02-09: each of these | Nones are one-offs. Fix
            # the frickin data instead.
            code: pr_pandas.typing.Series[Any]
            label: pr_pandas.typing.Series[str] | None
            description: pr_pandas.typing.Series[str]
            operational_status: pr_pandas.typing.Series[str] | None

        df: pr_pandas.typing.DataFrame[CodeDataFrame] = pd.DataFrame(
            {"code": [], "label": [], "description": []}
        )
        code_fixes: dict = {}
        ignored_codes: list = []
        model_config = ConfigDict(arbitrary_types_allowed=True)

        @field_serializer("df")
        def serialize_df(
            self, df: pr_pandas.typing.DataFrame[CodeDataFrame], _info
        ) -> pd.DataFrame:
            """Return DataFrame to avoid warnings from default serializer."""
            return df

    class PudlDescriptionComponents(PudlMeta):
        """Container to hold description configuration information.

        All of these parameters have reasonable defaults for most resources if left
        unset.  You must specify :attr:`PudlResourceDescriptor.description` as a
        dictionary, but you do not have to put anything in it so long as the resource id
        follows the standard pattern.
        """

        table_type_code: (
            Literal["assn", "codes", "entity", "scd", "timeseries", "forensics"] | None
        ) = None
        """Indicates the type of asset stored in this resource.

        If None or otherwise left unset, will be filled in with a default type parsed
        from the resource id string."""

        timeseries_resolution_code: (
            Literal[
                "quarterly",
                "yearly",
                "monthly",
                "hourly",
            ]
            | None
        ) = None
        """If this resource has
        :attr:`~PudlResourceDescriptor.PudlDescriptionComponents.table_type_code`
        timeseries, indicates the temporal resolution, otherwise None.  If
        :attr:`~PudlResourceDescriptor.PudlDescriptionComponents.table_type_code` is
        timeseries and this value is None or otherwise left unset, will be filled in
        with a default resolution parsed from the resource id string."""

        layer_code: (
            Literal["raw", "_core", "core", "out", "out_narrow", "test"] | None
        ) = None
        """Indicates the degree of processing applied to the data in this resource.  If
        None or otherwise left unset, will be filled in with a default layer parsed from
        the resource id string."""

        source_code: str | None = None
        """Indicates the source we wish to display for this resource; distinct from
        :attr:`PudlResourceDescriptor.source_ids` because here we want the majority
        source (or grouped source if truly mixed) and not a complete list of all sources
        used for this resource.  If set, should be a known data source shortcode like
        "eia923" or one of the grouped shortcodes from
        :data:`~pudl.metadata.descriptions.source_descriptions`.  If None or otherwise
        left unset, will be filled in with a default source parsed from the resource id
        string."""

        usage_warnings: list[str | dict] | None = None
        """List of string keys (for common warnings; see :mod:`warnings`) and dicts (for
        custom warnings) stating necessary precautions for using this resource.

        Usage Warnings are a way for us to quickly and skim-ably tell users about
        analysis hazards when using a particular table.  It has two goals:

        1. help users quickly reach a point of success in their use of our data, and
        2. reduce the incidence of repeated questions and bug-like reports due to these
           inescapable hazards.

        Reserve this field for severe and/or frequent problems an unfamiliar user may
        encounter, and list lighter or edge-case problems in
        :attr:`~PudlResourceDescriptor.PudlDescriptionComponents.additional_details_text`.

        The list can contain two kinds of entries:

        * a string, which should match one of the keys in
          :data:`~pudl.metadata.warnings.USAGE_WARNINGS`
        * a dict, which should contain two keys:

          * "type" - a short code for the warning, which doesn't need to be unique and
            will only appear in preview & debugging tooling, not to users
          * "description" - the one-to-two-sentence summary of a warning used only on
            this particular resource

        The system will automatically detect and include the following warnings based on
        the resource id string and schema information (see
        :meth:`~pudl.metadata.descriptions.ResourceDescriptionBuilder._assemble_usage_warnings`):

        * multiple_inputs
        * ferc_is_hard

        Any items provided here will be listed before the automatically detected
        warnings.

        If None or otherwise left unset, will be filled in with auto warnings only. If
        no auto warnings apply, hides the Usage Warnings section entirely."""

        availability_offset: int = 0
        """Partition offset of most recent data available from that claimed by the data
        source.

        Only permitted when ``availability_text`` is None or otherwise unset.
        Useful in cases where a particular resource both has no natural date column
        for row count partitioning, and is updated on a slower cadence than its
        source. For example, EIA 923 has yearly partitions, but while the
        monthly output tables receive data from the new year as soon as it is
        added to the source, the annual output tables aren't updated until the
        following year."""

        availability_text: str | None = None
        """Most recent data available. If None or otherwise left unset, will be
        filled in with the most recent partition listed in the row counts file
        for this resource. If this is None/unset **and** the row counts
        partition is null, then will be filled in with the most recent partition
        listed for the data source, optionally offset by ``availability_offset``
        partitions.

        Generally only set when a discontinued table does not use temporal partitioning
        in the row counts file, but we still know when its freshest data was from."""

        additional_summary_text: str | None = None
        """A brief (~one-line) description of the contents of this resource.
        If None or otherwise left unset, will be left blank.

        If filled, should support whichever of the following scenarios is most
        appropriate for this resource:

        * the :attr:`~PudlResourceDescriptor.PudlDescriptionComponents.table_type_code`
          is set or can be automatically detected: this value should complete the
          sentence corresponding to
          :data:`~pudl.metadata.descriptions.table_type_fragments` for this resource's
          :attr:`~PudlResourceDescriptor.PudlDescriptionComponents.table_type_code`
        * the :attr:`~PudlResourceDescriptor.PudlDescriptionComponents.table_type_code`
          is None/unset *and* the resource is not named according to a standard table
          type listed in :data:`~pudl.metadata.descriptions.table_type_fragments`: this
          value should be a complete sentence summarizing the contents of this resource
          at a similar level of detail.

        """
        additional_layer_text: str | None = None
        """Unusual details about this resource's level of processing that don't fall
        into the normal definition of raw/core/_core/out/etc.  If None or otherwise left
        unset, will be left blank.  This should only be set in truly obscure situations.
        If set, should be a complete sentence."""

        additional_source_text: str | None = None
        """A brief refinement on the source data for this table, such as indicating the
        Schedule or other section number.  If None or otherwise left unset, will be left
        blank.  If set, should make sense when displayed directly after the title of a
        datasource (see :data:`~pudl.metadata.descriptions.source_descriptions`);
        parentheticals work best here."""

        additional_primary_key_text: str | None = None
        """For resources with no primary key, a brief summary of what each row contains,
        and perhaps why a primary key doesn't make sense for this table.  If None or
        otherwise left unset, will be left blank.  If set, should be a complete sentence
        or two.

        This is generally not set when there is a primary key for the table.  If a
        primary key is available,
        :attr:`~PudlResourceDescriptor.PudlDescriptionComponents.additional_primary_key_text`
        will appear after the comma-delimited list of primary key columns."""

        additional_details_text: str | None = None
        """All other information about this resource's construction and intended use,
        including guidelines and recommendations for best results.  If None or otherwise
        left unset, will be left blank; hides the Additional Details section entirely.

        Q3 2025 Migration Mode variance: if :attr:`PudlResourceDescriptor.description`
        is a string, it gets moved here so you can see the old description content in
        the Additional Details section of the preview.

        May also include more-detailed explanations of listed usage warnings."""
        # TODO: drop migration mode variance after migration is complete

    # TODO (daz) 2024-02-09: with a name like "title" you might imagine all
    # resources would have one...
    title: str | None = None
    # TODO: the str type is legacy support and should be removed once we get all the metadata migrated
    description: PudlDescriptionComponents | str
    schema_: PudlSchemaDescriptor = pydantic.Field(alias="schema")
    encoder: PudlCodeMetadata | None = None
    source_ids: list[str] = pydantic.Field(alias="sources")
    etl_group_id: str = pydantic.Field(alias="etl_group")
    field_namespace_id: str = pydantic.Field(alias="field_namespace")
    create_database_schema: bool = True
    path: str | None = None
    extrapaths: list[str] | None = None
    dbt_source: str = "pudl"


class Resource(PudlMeta):
    """Tabular data resource (`package.resources[...]`).

    See https://specs.frictionlessdata.io/tabular-data-resource.

    Examples:
        A simple example illustrates the conversion to SQLAlchemy objects.

        >>> fields = [{'name': 'x', 'type': 'year', 'description': 'X'}, {'name': 'y', 'type': 'string', 'description': 'Y'}]
        >>> fkeys = [{'fields': ['x', 'y'], 'reference': {'resource': 'b', 'fields': ['x', 'y']}}]
        >>> schema = {'fields': fields, 'primary_key': ['x'], 'foreign_keys': fkeys}
        >>> resource = Resource(name='a', schema=schema, description='A')
        >>> table = resource.to_sql()
        >>> table.columns.x
        Column('x', BigInteger(), ForeignKey('b.x'), CheckConstraint(...), table=<a>, primary_key=True, nullable=False, comment='X')
        >>> table.columns.y
        Column('y', Text(), ForeignKey('b.y'), CheckConstraint(...), table=<a>, comment='Y')

        To illustrate harvesting operations,
        say we have a resource with two fields - a primary key (`id`) and a data field -
        which we want to harvest from two different dataframes.

        >>> from pudl.metadata.helpers import unique, as_dict
        >>> fields = [
        ...     {'name': 'id', 'type': 'integer', 'description': 'ID'},
        ...     {'name': 'x', 'type': 'integer', 'harvest': {'aggregate': unique, 'tolerance': 0.25}, 'description': 'X'}
        ... ]
        >>> resource = Resource(**{
        ...     'name': 'a',
        ...     'harvest': {'harvest': True},
        ...     'schema': {'fields': fields, 'primary_key': ['id']},
        ...     'description': 'A',
        ... })
        >>> dfs = {
        ...     'a': pd.DataFrame({'id': [1, 1, 2, 2], 'x': [1, 1, 2, 2]}),
        ...     'b': pd.DataFrame({'id': [2, 3, 3], 'x': [3, 4, 4]})
        ... }

        Skip aggregation to access all the rows concatenated from the input dataframes.
        The names of the input dataframes are used as the index.

        >>> df, _ = resource.harvest_dfs(dfs, aggregate=False)
        >>> df
            id  x
        df
        a    1  1
        a    1  1
        a    2  2
        a    2  2
        b    2  3
        b    3  4
        b    3  4

        Field names and data types are enforced.

        >>> resource.to_pandas_dtypes() == df.dtypes.apply(str).to_dict()
        True

        Alternatively, aggregate by primary key
        (the default when :attr:`harvest`. ``harvest=True``)
        and report aggregation errors.

        >>> df, report = resource.harvest_dfs(dfs)
        >>> df
               x
        id
        1      1
        2   <NA>
        3      4
        >>> report['stats']
        {'all': 2, 'invalid': 1, 'tolerance': 0.0, 'actual': 0.5}
        >>> report['fields']['x']['stats']
        {'all': 3, 'invalid': 1, 'tolerance': 0.25, 'actual': 0.33...}
        >>> report['fields']['x']['errors']
        id
        2    Not unique.
        Name: x, dtype: object

        Customize the error values in the error report.

        >>> error = lambda x, e: as_dict(x)
        >>> df, report = resource.harvest_dfs(
        ...    dfs, aggregate_kwargs={'raised': False, 'error': error}
        ... )
        >>> report['fields']['x']['errors']
        id
        2    {'a': [2, 2], 'b': [3]}
        Name: x, dtype: object

        Limit harvesting to the input dataframe of the same name
        by setting :attr:`harvest`. ``harvest=False``.

        >>> resource.harvest.harvest = False
        >>> df, _ = resource.harvest_dfs(dfs, aggregate_kwargs={'raised': False})
        >>> df
            id  x
        df
        a    1  1
        a    1  1
        a    2  2
        a    2  2

        Harvesting can also handle conversion to longer time periods.
        Period harvesting requires primary key fields with a ``datetime`` data type,
        except for ``year`` fields which can be integer.

        >>> fields = [{'name': 'report_year', 'type': 'year', 'description': 'Report year'}]
        >>> resource = Resource(**{
        ...     'name': 'table', 'harvest': {'harvest': True},
        ...     'schema': {'fields': fields, 'primary_key': ['report_year']},
        ...     'description': 'Table',
        ... })
        >>> df = pd.DataFrame({'report_date': ['2000-02-02', '2000-03-03']})
        >>> resource.format_df(df)
          report_year
        0  2000-01-01
        1  2000-01-01
        >>> df = pd.DataFrame({'report_year': [2000, 2000]})
        >>> resource.format_df(df)
          report_year
        0  2000-01-01
        1  2000-01-01
    """

    name: SnakeCase
    title: String | None = None
    description: String
    harvest: ResourceHarvest = ResourceHarvest()
    # "schema" is the Frictionless datapackage property name, so it can't be renamed.
    # It shadows the deprecated pydantic v1 BaseModel.schema() classmethod.
    schema: Schema  # type: ignore[bad-override-mutable-attribute]
    # Alias required to avoid shadowing Python built-in format()
    format_: String | None = pydantic.Field(alias="format", default=None)
    mediatype: String | None = None
    dialect: dict[str, str] | None = None
    contributors: list[Contributor] = []
    licenses: list[License] = []
    sources: list[DataSource] = []
    keywords: list[String] = []
    encoder: Encoder | None = None
    path: str = pydantic.Field(default_factory=lambda data: f"{data['name']}.parquet")
    extrapaths: list[str] | None = None
    field_namespace: FieldNamespace | None = None
    etl_group: EtlGroup | None = None
    dbt_source: str = "pudl"
    create_database_schema: bool = True

    _check_unique = field_validator("contributors", "keywords", "licenses", "sources")(
        _check_unique
    )

    @property
    def sphinx_ref_name(self):
        """Get legal Sphinx ref name.

        Sphinx throws an error when creating a cross ref target for
        a resource that has a preceding underscore. It is
        also possible for resources to have identical names
        when the preceding underscore is removed. This function
        adds a preceding 'i' to cross ref targets for resources
        with preceding underscores. The 'i' will not be rendered
        in the docs, only in the .rst files the hyperlinks.
        """
        if self.name.startswith("_"):
            return f"i{self.name}"
        return self.name

    @field_validator("schema")
    @classmethod
    def _check_harvest_primary_key(cls, value, info: ValidationInfo):
        if info.data["harvest"].harvest and not value.primary_key:
            raise ValueError("Harvesting requires a primary key")
        return value

    @staticmethod
    def dict_from_id(resource_id: str) -> dict:
        """Construct dictionary from PUDL identifier (`resource.name`)."""
        descriptor = PudlResourceDescriptor.model_validate(
            RESOURCE_METADATA[resource_id]
        )
        return Resource.dict_from_resource_descriptor(resource_id, descriptor)

    @staticmethod
    def _resolve_references_from_resource_descriptor(  # noqa: C901
        resource_id: str,
        descriptor: PudlResourceDescriptor,
    ) -> dict:
        """Partially constructs a Resource-shaped dict from a PudlResourceDescriptor.

        * ``schema.fields``

          * Field names are expanded (:meth:`Field.from_id`).
          * Field attributes are replaced with any specific to the
            ``resource.group`` and ``field.name``.

        * ``sources``: Source ids are expanded (:meth:`Source.from_id`).
        * ``licenses``: License ids are expanded (:meth:`License.from_id`).
        * ``contributors``: Contributor ids are fetched by source ids,
          then expanded (:meth:`Contributor.from_id`).
        * ``keywords``: Keywords are fetched by source ids.
        * ``schema.foreign_keys``: Foreign keys are fetched by resource name.

        **Does not compute** resource description text and field encoders.
        """
        obj = descriptor.model_dump(by_alias=True, exclude_none=True)
        obj["name"] = resource_id
        schema = obj["schema"]
        # Expand fields
        if "fields" in schema:
            fields = []
            for name in schema["fields"]:
                # Lookup field by name
                value = Field.dict_from_id(name)
                # Update with any custom group-level metadata
                namespace = obj.get("field_namespace")
                namespace_metadata = (
                    FIELD_METADATA_BY_NAMESPACE.get(namespace, {}) if namespace else {}
                )
                if name in namespace_metadata:
                    value = {**value, **namespace_metadata[name]}
                # Update with any custom resource-level metadata
                if name in FIELD_METADATA_BY_RESOURCE.get(resource_id, {}):
                    value = {**value, **FIELD_METADATA_BY_RESOURCE[resource_id][name]}
                fields.append(value)
            schema["fields"] = fields
        # Expand sources
        sources = obj.get("sources", [])
        obj["sources"] = [
            DataSource.from_id(value) for value in sources if value in SOURCES
        ]
        # Expand licenses (assign CC-BY-4.0 by default)
        licenses = obj.get("licenses", ["cc-by-4.0"])
        obj["licenses"] = [License.dict_from_id(value) for value in licenses]
        # Lookup and insert contributors
        if "contributors" in schema:
            raise ValueError("Resource metadata contains explicit contributors")
        contributors = []
        for source in sources:
            if source in SOURCES:
                contributors.extend(DataSource.from_id(source).contributors)
        obj["contributors"] = set(contributors)
        # Lookup and insert keywords
        if "keywords" in schema:
            raise ValueError("Resource metadata contains explicit keywords")
        keywords = []
        for source in sources:
            if source in SOURCES:
                keywords.extend(DataSource.from_id(source).keywords)
        obj["keywords"] = sorted(set(keywords))
        # Insert foreign keys
        schema["foreign_keys"] = FOREIGN_KEYS.get(resource_id, [])
        # Delete foreign key rules
        if "foreign_key_rules" in schema:
            del schema["foreign_key_rules"]
        return obj

    @staticmethod
    def dict_from_resource_descriptor(  # noqa: C901
        resource_id: str,
        descriptor: PudlResourceDescriptor,
    ) -> dict:
        """Get a Resource-shaped dict from a PudlResourceDescriptor.

        * `schema.fields`

          * Field names are expanded (:meth:`Field.from_id`).
          * Field attributes are replaced with any specific to the
            `resource.group` and `field.name`.

        * `sources`: Source ids are expanded (:meth:`Source.from_id`).
        * `licenses`: License ids are expanded (:meth:`License.from_id`).
        * `contributors`: Contributor ids are fetched by source ids,
          then expanded (:meth:`Contributor.from_id`).
        * `keywords`: Keywords are fetched by source ids.
        * `schema.foreign_keys`: Foreign keys are fetched by resource name.
        * `description`: Full description text block is rendered from its component parts.
        """
        # swap string names for proper objects
        obj = Resource._resolve_references_from_resource_descriptor(
            resource_id, descriptor
        )

        # overwrite description components with rendered text block
        obj["description"] = (
            descriptions.ResourceDescriptionBuilder(
                resource_id,
                obj,
            )
            .build()
            .jinja_render(_get_jinja_environment())
        )

        # Add encoders to columns as appropriate, based on FKs.
        # Foreign key relationships determine the set of codes to use
        for fk in obj["schema"]["foreign_keys"]:
            # Only referenced tables with an associated encoder indicate
            # that the column we're looking at should have an encoder
            # attached to it. All of these FK relationships must have simple
            # single-column keys.
            encoder = Encoder.dict_from_id(fk["reference"]["resource"])
            if len(fk["fields"]) != 1 and encoder:
                raise ValueError(
                    "Encoder for table with a composite primary key: "
                    f"{fk['reference']['resource']}"
                )
            if len(fk["fields"]) == 1 and encoder:
                # fk["fields"] is a one element list, get the one element:
                field = fk["fields"][0]
                for f in obj["schema"]["fields"]:
                    if f["name"] == field:
                        f["encoder"] = encoder
                        break

        return obj

    @classmethod
    def from_id(cls, x: str) -> Resource:
        """Construct from PUDL identifier (`resource.name`)."""
        return cls(**cls.dict_from_id(x))

    def get_field(self, name: str) -> Field:
        """Return field with the given name if it's part of the Resources."""
        names = [field.name for field in self.schema.fields]
        if name not in names:
            raise KeyError(f"The field {name} is not part of the {self.name} schema.")
        return self.schema.fields[names.index(name)]

    def get_field_names(self) -> list[str]:
        """Return a list of all the field names in the resource schema."""
        return [field.name for field in self.schema.fields]

    def to_sql(
        self,
        metadata: sa.MetaData | None = None,
        dialect: Literal["sqlite", "duckdb"] = "sqlite",
        check_types: bool = True,
        check_values: bool = True,
        include_foreign_keys: bool = True,
    ) -> sa.Table:
        """Return equivalent SQL Table.

        Args:
            metadata: SQLAlchemy metadata to attach the table to.
            dialect: passed through to each field's :meth:`Field.to_sql`.
            check_types: passed through to each field's :meth:`Field.to_sql`.
                Ignored under the ``duckdb`` dialect (see :meth:`Field._to_sql_duckdb`).
            check_values: passed through to each field's :meth:`Field.to_sql`.
            include_foreign_keys: if False, omit foreign key constraints entirely.
                DuckDB enforces these at insert time by validating against the
                referenced table while SQLite does not.

        The table itself gets a ``comment`` of :attr:`description`, mirroring the
        per-column comments each field already gets from :meth:`Field.to_sql`.
        SQLite's dialect has no table (or column) comment support at all
        (``supports_comments`` is False), so ``create_all()`` silently drops it
        there -- same as it already does for column comments. DuckDB does support
        table comments, so they're written for real and visible via
        ``duckdb_tables()``/``information_schema``.
        """
        if metadata is None:
            metadata = sa.MetaData()
        # A FK column and the coding table's own PK column it references need to
        # resolve to the same DuckDB ENUM type name when both have an "enum"
        # constraint (see Field._to_sql_duckdb) -- but they're never named the
        # same thing (e.g. "contract_type_code" vs. "code"). Map each such field
        # name to the coding table's resource name, which both sides can share.
        enum_type_basenames: dict[str, str] = {}
        if include_foreign_keys:
            for fk in self.schema.foreign_keys:
                for fk_field_name in fk.fields:
                    enum_type_basenames[fk_field_name] = fk.reference.resource
        if RESOURCE_METADATA.get(self.name, {}).get("encoder"):
            for pk_field_name in self.schema.primary_key:
                enum_type_basenames.setdefault(pk_field_name, self.name)
        columns = [
            f.to_sql(
                dialect=dialect,
                check_types=check_types,
                check_values=check_values,
                enum_type_basename=enum_type_basenames.get(f.name),
            )
            for f in self.schema.fields
        ]
        constraints: list[sa.Constraint] = []
        if self.schema.primary_key:
            constraints.append(sa.PrimaryKeyConstraint(*self.schema.primary_key))
        if include_foreign_keys:
            for key in self.schema.foreign_keys:
                constraints.append(key.to_sql())
        return sa.Table(
            self.name, metadata, *columns, *constraints, comment=self.description
        )

    def to_frictionless(self) -> frictionless.Resource:
        """Convert to a Frictionless Resource."""
        schema = frictionless.Schema(
            fields=[f.to_frictionless() for f in self.schema.fields],
            primary_key=self.schema.primary_key,
            foreign_keys=[fk.to_frictionless() for fk in self.schema.foreign_keys],
        )
        if self.schema.pk_check_chunk_field:
            schema.custom["pk_check_chunk_field"] = self.schema.pk_check_chunk_field

        resource = frictionless.Resource(
            name=self.name,
            title=self.title,
            description=self.description,
            sources=[{"title": source.title} for source in self.sources],
            licenses=[
                lic.model_dump(mode="json", exclude_none=True) for lic in self.licenses
            ],
            schema=schema,
            path=self.path,
            extrapaths=self.extrapaths or [],
        )
        if self.keywords:
            resource.custom["keywords"] = list(self.keywords)
        if self.contributors:
            resource.custom["contributors"] = [
                c.model_dump(mode="json", exclude_none=True) for c in self.contributors
            ]
        return resource

    def to_pyarrow(self) -> pa.Schema:
        """Construct a PyArrow schema for the resource."""
        fields = [field.to_pyarrow() for field in self.schema.fields]
        metadata = {"description": self.description}
        if self.schema.primary_key is not None:
            metadata |= {"primary_key": ",".join(self.schema.primary_key)}
        return pa.schema(fields=fields, metadata=metadata)

    def to_duckdb_dtypes(
        self, conn: duckdb.DuckDBPyConnection
    ) -> dict[str, duckdb.sqltypes.DuckDBPyType]:
        """Return Polars data type of each field by field name."""
        return {f.name: f.to_duckdb_dtype(conn) for f in self.schema.fields}

    def to_polars_dtypes(self) -> pl.Schema:
        """Return Polars data type of each field by field name."""
        return pl.Schema({f.name: f.to_polars_dtype() for f in self.schema.fields})

    def to_pandas_dtypes(self) -> dict[str, PandasDtype]:
        """Return Pandas data type of each field by field name."""
        return {f.name: f.to_pandas_dtype() for f in self.schema.fields}

    def match_primary_key(self, names: Iterable[str]) -> dict[str, str] | None:
        """Match primary key fields to input field names.

        An exact match is required unless :attr:`harvest` .`harvest=True`,
        in which case periodic names may also match a basename with a smaller period.

        Args:
            names: Field names.

        Raises:
            ValueError: Field names are not unique.
            ValueError: Multiple field names match primary key field.

        Returns:
            The name matching each primary key field (if any) as a :class:`dict`,
            or ``None`` if not all primary key fields have a match.

        Examples:
            >>> fields = [{'name': 'x_year', 'type': 'year', 'description': 'Year'}]
            >>> schema = {'fields': fields, 'primary_key': ['x_year']}
            >>> resource = Resource(name='r', schema=schema, description='R')

            By default, when :attr:`harvest` .`harvest=False`,
            exact matches are required.

            >>> resource.harvest.harvest
            False
            >>> resource.match_primary_key(['x_month']) is None
            True
            >>> resource.match_primary_key(['x_year', 'x_month'])
            {'x_year': 'x_year'}

            When :attr:`harvest` .`harvest=True`,
            in the absence of an exact match,
            periodic names may also match a basename with a smaller period.

            >>> resource.harvest.harvest = True
            >>> resource.match_primary_key(['x_year', 'x_month'])
            {'x_year': 'x_year'}
            >>> resource.match_primary_key(['x_month'])
            {'x_month': 'x_year'}
            >>> resource.match_primary_key(['x_month', 'x_date'])
            Traceback (most recent call last):
            ValueError: ... {'x_month', 'x_date'} match primary key field 'x_year'
        """
        names = list(names)
        if len(names) != len(set(names)):
            raise ValueError("Field names are not unique")
        keys = self.schema.primary_key or []
        if self.harvest.harvest:
            remaining = set(names)
            matches = {}
            for key in keys:
                match = None
                if key in remaining:
                    # Use exact match if present
                    match = key
                elif split_period(key)[1]:
                    # Try periodic alternatives
                    periods = expand_periodic_column_names([key])
                    matching = remaining.intersection(periods)
                    if len(matching) > 1:
                        raise ValueError(
                            f"Multiple field names {matching} "
                            f"match primary key field '{key}'"
                        )
                    if len(matching) == 1:
                        match = list(matching)[0]
                if match:
                    matches[match] = key
                    remaining.remove(match)
        else:
            matches = {key: key for key in keys if key in names}
        return matches if len(matches) == len(keys) else None

    def format_df(
        self, df: pd.DataFrame | gpd.GeoDataFrame | None = None
    ) -> pd.DataFrame | gpd.GeoDataFrame:
        """Format a dataframe according to the resources's table schema.

        * DataFrame columns not in the schema are dropped.
        * Any columns missing from the DataFrame are added with the right dtype, but
          will be empty.
        * All columns are cast to their specified pandas dtypes.
        * Primary key columns must be present and non-null.
        * Periodic primary key fields are snapped to the start of the desired period.
        * If the primary key fields could not be matched to columns in ``df``
          (:meth:`match_primary_key`) or if ``df=None``, an empty dataframe is returned.

        Args:
            df: Dataframe to format.

        Returns:
            Dataframe with column names and data types matching the resource fields.
        """
        dtypes = self.to_pandas_dtypes()
        if df is None:
            return pd.DataFrame({n: pd.Series(dtype=d) for n, d in dtypes.items()})
        matches = self.match_primary_key(df.columns)
        if matches is None:
            # Primary key present but no matches were found
            return self.format_df()
        # Rename periodic key columns (if any) to the requested period
        df = df.rename(columns=matches)
        # Cast integer year fields to datetime
        for field in self.schema.fields:
            if (
                field.type == "year"
                and field.name in df
                and pd.api.types.is_integer_dtype(df[field.name])
            ):
                df[field.name] = pd.to_datetime(df[field.name], format="%Y")
            if field.constraints.enum and field.type == "string" and field.name in df:
                uncategorized = [
                    value
                    for value in df[field.name].dropna().unique()
                    if value not in field.constraints.enum
                ]
                if uncategorized:
                    raise ValueError(
                        f"Values in {field.name} column are not included in "
                        f"the field's enum constraint: {uncategorized}."
                    )
        df = (
            # Reorder columns and insert missing columns
            df.reindex(columns=list(dtypes))
            # Coerce columns to correct data type
            .astype(dtypes)
        )
        # Convert periodic key columns to the requested period
        for df_key, key in matches.items():
            _, period = split_period(key)
            if period and df_key != key:
                df[key] = PERIODS[period](df[key])
        return df

    def enforce_schema(
        self, df: pd.DataFrame | gpd.GeoDataFrame
    ) -> pd.DataFrame | gpd.GeoDataFrame:
        """Drop columns not in the DB schema and enforce specified types."""
        expected_cols = pd.Index(self.get_field_names())
        missing_cols = list(expected_cols.difference(df.columns))
        if missing_cols:
            raise ValueError(
                f"{self.name}: Missing columns found when enforcing table "
                f"schema: {missing_cols}\n\nExisting columns:{df.columns}"
            )

        # Log warning if columns in dataframe are getting dropped in write
        dropped_columns = list(df.columns.difference(expected_cols))
        if dropped_columns:
            logger.info(
                "The following columns are getting dropped when the table is written:"
                f"{dropped_columns}. This is often the intended behavior. If you want "
                "to keep any of these columns, add them to the metadata.resources "
                "fields."
            )

        df = self.format_df(df)
        if errors := self.check_primary_key(df):
            raise ValueError(
                f"{self.name}: " + "\n".join(str(error) for error in errors)
            )
        return df

    def check_primary_key(
        self,
        data: pd.DataFrame | gpd.GeoDataFrame | pl.LazyFrame,
    ) -> list[SchemaError]:
        """Validate this resource's primary key for uniqueness and non-nullness.

        Primary keys are validated to be unique and non-null. Returns every violation
        found as a list of :class:`pandera.errors.SchemaError` (empty list if none).
        Callers that want a hard failure (e.g. :meth:`enforce_schema` and
        :func:`pudl.helpers.get_parquet_table`) should check the returned list and raise
        themselves; a Dagster asset check instead combines it with other schema/content
        errors into one report rather than stopping at whichever is found first.

        For tables large enough that checking uniqueness in a single pass is
        impractical, the check is chunked by ``self.schema.pk_check_chunk_field`` when
        set -- by calendar year if it's a date/datetime column, by exact distinct value
        otherwise (see ``_chunk_filters``). Only meaningful for a Polars ``LazyFrame``;
        ignored for pandas/geopandas, which are already fully loaded into memory.

        Args:
            data: DataFrame, GeoDataFrame, or LazyFrame to check against the primary key
                defined in this resource's schema.

        Returns:
            List of :class:`pandera.errors.SchemaError` for each primary key violation
            found (empty if none).
        """
        if not self.schema.primary_key:
            return []

        if isinstance(data, pl.LazyFrame):
            return self._check_primary_key_polars(data)
        return self._check_primary_key_pandas(data)

    def _check_primary_key_pandas(
        self, df: pd.DataFrame | gpd.GeoDataFrame
    ) -> list[SchemaError]:
        """Check a pandas DataFrame for primary key uniqueness and non-nullness.

        Does not do any chunking, since pandas DataFrames are already fully loaded into
        memory.

        Args:
            df: DataFrame to check.

        Returns:
            List of :class:`pandera.errors.SchemaError` for each primary key violation
            found (empty if none).
        """
        pk = self.schema.primary_key
        schema = pr_pandas.DataFrameSchema(name=self.name)
        errors: list[SchemaError] = []

        dupes = df[df.duplicated(subset=pk, keep=False)].sort_values(pk)
        if not dupes.empty:
            errors.append(
                SchemaError(
                    schema=schema,
                    data=None,
                    message=(
                        f"{len(dupes)}/{len(df)} duplicate primary keys ({pk=}):\n"
                        f"{dupes.head()}{'\n...' if len(dupes) > 5 else ''}"
                    ),
                    check="multiple_fields_uniqueness",
                    reason_code=SchemaErrorReason.DUPLICATES,
                    column_name=self.name,
                )
            )

        nulls = df[df[pk].isna().any(axis=1)]
        if not nulls.empty:
            errors.append(
                SchemaError(
                    schema=schema,
                    data=None,
                    message=f"Null values found in primary key columns:\n{nulls}",
                    check="not_nullable",
                    reason_code=SchemaErrorReason.SERIES_CONTAINS_NULLS,
                    column_name=self.name,
                )
            )

        return errors

    def _check_primary_key_polars(self, lf: pl.LazyFrame) -> list[SchemaError]:
        """Validate LazyFrame primary-key is unique and non-null.

        Uses a single group-by/count/filter reduction, run with ``engine="streaming"``,
        to minimize memory usage. For tables large enough that checking uniqueness in
        a single pass is impractical, the check is chunked by
        ``self.schema.pk_check_chunk_field`` when set -- by calendar year if it's a
        date/datetime column, by exact distinct value otherwise.

        Args:
            lf: LazyFrame to check.

        Returns:
            List of :class:`pandera.errors.SchemaError` for each primary key violation
            found (empty if none).
        """
        pk = self.schema.primary_key
        narrow = lf.select(pk)

        errors: list[SchemaError] = []

        nulls = self._find_null_primary_keys(narrow, pk)
        if nulls.height > 0:
            errors.append(self._null_primary_key_error(nulls))

        if pk_check_chunk_field := self.schema.pk_check_chunk_field:
            chunks = [
                narrow.filter(f)
                for f in self._chunk_filters(narrow, pk_check_chunk_field)
            ]
        else:
            chunks = [narrow]

        for chunk in chunks:
            duplicates = self._find_duplicate_primary_keys(chunk, pk)
            if duplicates.height > 0:
                errors.append(self._duplicate_primary_key_error(duplicates))
        return errors

    @staticmethod
    def _find_null_primary_keys(
        lf: pl.LazyFrame, primary_key: list[str]
    ) -> pl.DataFrame:
        """Return rows where any primary-key column is null."""
        return lf.filter(
            pl.any_horizontal(pl.col(c).is_null() for c in primary_key)
        ).collect(engine="streaming")

    @staticmethod
    def _find_duplicate_primary_keys(
        lf: pl.LazyFrame, primary_key: list[str]
    ) -> pl.DataFrame:
        """Return the primary-key combinations that appear more than once in ``lf``.

        Uses a single group-by/count/filter reduction, run with ``engine="streaming"``
        to minimize memory usage. For comparison, on the largest quarter of EQR
        transaction data (228M rows) this method uses ~33GB of memory and takes ~3.4s,
        versus ~109GB and 152s for pandera's built-in check on the same data.

        Args:
            lf: LazyFrame to check.
            primary_key: List of column names to check for uniqueness.

        Returns:
            DataFrame of primary-key combinations that appear more than once in ``lf``.
        """
        return (
            lf.group_by(primary_key)
            .agg(_pk_count=pl.len())
            .filter(pl.col("_pk_count") > 1)
            .collect(engine="streaming")
        )

    @staticmethod
    def _chunk_filters(lf: pl.LazyFrame, pk_check_chunk_field: str) -> list[pl.Expr]:
        """Build filter expressions that partition ``lf`` by ``pk_check_chunk_field``.

        Every filter is a literal comparison directly against ``pk_check_chunk_field``'s
        own stored values -- always a one-calendar-year range for date/datetime
        columns (chunking is annual only; no other granularity is supported), an
        equality comparison against each distinct value otherwise -- never a derived
        expression. This matters for two reasons:

        1. Correctness: since ``pk_check_chunk_field`` is required to be part of the
           primary key, two rows sharing a composite key necessarily share the
           same value of it, so a boundary drawn directly on that column's own
           value can never split a duplicate pair across chunks. Deriving the
           boundary from some other, only approximately-correlated column would
           not have this guarantee -- e.g. EPACEMS' separately stored `year`
           field reflects reporting period, not the UTC timestamp, and disagrees
           with `operating_datetime_utc.dt.year()` for hundreds of rows a year
           near timezone-shifted boundaries.
        2. Efficiency: a literal comparison against a stored column stays
           eligible for Parquet row-group pruning, since Polars can compare it
           directly to each row group's min/max statistics without decoding any
           data. A filter on a *derived* expression (e.g. `.dt.year() == y`)
           cannot be pushed down the same way, so Polars must read and decode
           every row group on every chunk iteration regardless of whether that
           chunk's rows are actually present. Measured on our billion-row table:
           ~0.02s to select one year's rows via a literal range filter, vs ~0.56s
           via a `.dt.year()` filter for the same result.

        PUDL's long time-series tables are written and physically stored in
        temporal (or, for `core_ferceqr__transactions`, filer) order, so this
        pruning is not theoretical: EPACEMS' row groups are each confined to a
        single calendar year, and most of `core_ferceqr__transactions`' row
        groups are confined to a single seller.
        """
        dtype = lf.select(pk_check_chunk_field).collect_schema()[pk_check_chunk_field]

        if dtype in (pl.Date, pl.Datetime):
            bounds = lf.select(
                _min=pl.col(pk_check_chunk_field).min(),
                _max=pl.col(pk_check_chunk_field).max(),
            ).collect(engine="streaming")
            min_year = bounds["_min"][0].year
            max_year = bounds["_max"][0].year
            boundary = dt.date if dtype == pl.Date else dt.datetime
            return [
                pl.col(pk_check_chunk_field).is_between(
                    boundary(year, 1, 1), boundary(year + 1, 1, 1), closed="left"
                )
                for year in range(min_year, max_year + 1)
            ]

        values = (
            lf.select(pk_check_chunk_field)
            .unique()
            .collect(engine="streaming")
            .get_column(pk_check_chunk_field)
            .to_list()
        )
        return [pl.col(pk_check_chunk_field) == value for value in values]

    def _duplicate_primary_key_error(self, duplicates: pl.DataFrame) -> SchemaError:
        """Build a SchemaError describing duplicate primary-key combinations."""
        primary_key = self.schema.primary_key
        return SchemaError(
            schema=pr_polars.DataFrameSchema(name=self.name),
            data=None,
            # A short summary, not the full table -- callers that want the
            # actual offending rows should use failure_cases/failure_case_count
            # (see asset_checks._process_schema_errors), not this string.
            message=(
                f"columns {tuple(primary_key)!r} not unique: "
                f"{duplicates.height} duplicate combinations"
            ),
            check="multiple_fields_uniqueness",
            reason_code=SchemaErrorReason.DUPLICATES,
            failure_cases=duplicates,
            # Every row here already *is* a failure, so this is a same-length,
            # all-False stand-in for a real per-row check_output.
            check_output=pl.DataFrame({CHECK_OUTPUT_KEY: [False] * duplicates.height}),
            column_name=self.name,
        )

    def _null_primary_key_error(self, nulls: pl.DataFrame) -> SchemaError:
        """Build a SchemaError describing null primary-key values."""
        primary_key = self.schema.primary_key
        return SchemaError(
            schema=pr_polars.DataFrameSchema(name=self.name),
            data=None,
            # A short summary, not the full table -- callers that want the
            # actual offending rows should use failure_cases/failure_case_count
            # (see asset_checks._process_schema_errors), not this string.
            message=(
                f"columns {tuple(primary_key)!r}: {nulls.height} rows with a "
                "null primary-key value"
            ),
            check="not_nullable",
            reason_code=SchemaErrorReason.SERIES_CONTAINS_NULLS,
            failure_cases=nulls,
            # Every row here already *is* a failure, so this is a same-length,
            # all-False stand-in for a real per-row check_output.
            check_output=pl.DataFrame({CHECK_OUTPUT_KEY: [False] * nulls.height}),
            column_name=self.name,
        )

    def aggregate_df(
        self, df: pd.DataFrame, raised: bool = False, error: Callable | None = None
    ) -> tuple[pd.DataFrame, dict]:
        """Aggregate dataframe by primary key.

        The dataframe is grouped by primary key fields
        and aggregated with the aggregate function of each field
        (:attr:`schema_`. ``fields[*].harvest.aggregate``).

        The report is formatted as follows:

        * ``valid`` (bool): Whether resource is valid.
        * ``stats`` (dict): Error statistics for resource fields.
        * ``fields`` (dict):

          * ``<field_name>`` (str)

            * ``valid`` (bool): Whether field is valid.
            * ``stats`` (dict): Error statistics for field groups.
            * ``errors`` (:class:`pandas.Series`): Error values indexed by primary key.

          * ...

        Each ``stats`` (dict) contains the following:

        * ``all`` (int): Number of entities (field or field group).
        * ``invalid`` (int): Invalid number of entities.
        * ``tolerance`` (float): Fraction of invalid entities below which
          parent entity is considered valid.
        * ``actual`` (float): Actual fraction of invalid entities.

        Args:
            df: Dataframe to aggregate. It is assumed to have column names and
              data types matching the resource fields.
            raised: Whether aggregation errors are raised or
               replaced with :obj:`np.nan` and returned in an error report.
            error: A function with signature ``f(x, e) -> Any``,
              where ``x`` are the original field values as a :class:`pandas.Series`
              and ``e`` is the original error.
              If provided, the returned value is reported instead of ``e``.

        Raises:
            ValueError: A primary key is required for aggregating.

        Returns:
            The aggregated dataframe indexed by primary key fields,
            and an aggregation report (descripted above)
            that includes all aggregation errors and whether the result
            meets the resource's and fields' tolerance.
        """
        if not self.schema.primary_key:
            raise ValueError("A primary key is required for aggregating")
        aggfuncs = {
            f.name: f.harvest.aggregate
            for f in self.schema.fields
            if f.name not in self.schema.primary_key
        }
        df, report = groupby_aggregate(
            df,
            by=self.schema.primary_key,
            aggfuncs=aggfuncs,
            raised=raised,
            error=error,
        )
        report = self._build_aggregation_report(df, report)
        return df, report

    def _build_aggregation_report(self, df: pd.DataFrame, errors: dict) -> dict:
        """Build report from aggregation errors.

        Args:
            df: Harvested dataframe (see :meth:`harvest_dfs`).
            errors: Aggregation errors (see :func:`groupby_aggregate`).

        Returns:
            Aggregation report, as described in :meth:`aggregate_df`.
        """
        nrows, ncols = df.reset_index().shape
        freports = {}
        for field in self.schema.fields:
            nerrors = errors[field.name].size if field.name in errors else 0
            stats = {
                "all": nrows,
                "invalid": nerrors,
                "tolerance": field.harvest.tolerance,
                "actual": nerrors / nrows if nrows else 0,
            }
            freports[field.name] = {
                "valid": stats["actual"] <= stats["tolerance"],
                "stats": stats,
                "errors": errors.get(field.name),
            }
        nerrors = sum(not f["valid"] for f in freports.values())
        stats = {
            "all": ncols,
            "invalid": nerrors,
            "tolerance": self.harvest.tolerance,
            "actual": nerrors / ncols,
        }
        return {
            "valid": stats["actual"] <= stats["tolerance"],
            "stats": stats,
            "fields": freports,
        }

    def harvest_dfs(
        self,
        dfs: dict[str, pd.DataFrame],
        aggregate: bool | None = None,
        aggregate_kwargs: dict[str, Any] = {},
        format_kwargs: dict[str, Any] = {},
    ) -> tuple[pd.DataFrame, dict]:
        """Harvest from named dataframes.

        For standard resources (:attr:`harvest`. ``harvest=False``), the columns
        matching all primary key fields and any data fields are extracted from
        the input dataframe of the same name.

        For harvested resources (:attr:`harvest`. ``harvest=True``), the columns
        matching all primary key fields and any data fields are extracted from
        each compatible input dataframe, and concatenated into a single
        dataframe.  Periodic key fields (e.g. 'report_month') are matched to any
        column of the same name with an equal or smaller period (e.g.
        'report_day') and snapped to the start of the desired period.

        If ``aggregate=False``, rows are indexed by the name of the input dataframe.
        If ``aggregate=True``, rows are indexed by primary key fields.

        Args:
            dfs: Dataframes to harvest.
            aggregate: Whether to aggregate the harvested rows by their primary key.
                By default, this is ``True`` if ``self.harvest.harvest=True`` and
                ``False`` otherwise.
            aggregate_kwargs: Optional arguments to :meth:`aggregate_df`.
            format_kwargs: Optional arguments to :meth:`format_df`.

        Returns:
            A dataframe harvested from the dataframes, with column names and
            data types matching the resource fields, alongside an aggregation
            report.
        """
        if aggregate is None:
            aggregate = self.harvest.harvest
        if self.harvest.harvest:
            # Harvest resource from all inputs where all primary key fields are present
            samples = {}
            for name, df in dfs.items():
                samples[name] = self.format_df(df, **format_kwargs)
                # Pass input names to aggregate via the index
                samples[name].index = pd.Index([name] * len(samples[name]), name="df")
            df = pd.concat(samples.values())
        elif self.name in dfs:
            # Subset resource from input of same name
            df = self.format_df(dfs[self.name], **format_kwargs)
            # Pass input names to aggregate via the index
            df.index = pd.Index([self.name] * df.shape[0], name="df")
        else:
            return self.format_df(df=None, **format_kwargs), {}
        if aggregate:
            return self.aggregate_df(df, **aggregate_kwargs)
        return df, {}

    def to_rst(self, docs_dir: DirectoryPath, path: str) -> None:
        """Output to an RST file."""
        template = _get_jinja_environment(docs_dir).get_template("resource.rst.jinja")
        rendered = template.render(resource=self)
        Path(path).write_text(rendered)

    def encode(self, df: pd.DataFrame) -> pd.DataFrame:
        """Standardize coded columns using the foreign column they refer to."""
        for field in self.schema.fields:
            if field.encoder and field.name in df.columns:
                logger.info(f"Recoding {self.name}.{field.name}")
                df[field.name] = field.encoder.encode(
                    col=df[field.name], dtype=field.to_pandas_dtype()
                )
        return df


# ---- Package ---- #


class Package(PudlMeta):
    """Tabular data package.

    See https://specs.frictionlessdata.io/data-package.

    Examples:
        Foreign keys between resources are checked for completeness and consistency.

        >>> fields = [{'name': 'x', 'type': 'year', 'description': 'X'}, {'name': 'y', 'type': 'string', 'description': 'Y'}]
        >>> fkey = {'fields': ['x', 'y'], 'reference': {'resource': 'b', 'fields': ['x', 'y']}}
        >>> schema = {'fields': fields, 'primary_key': ['x'], 'foreign_keys': [fkey]}
        >>> a = Resource(name='a', schema=schema, description='A')
        >>> b = Resource(name='b', schema=Schema(fields=fields, primary_key=['x']), description='B')
        >>> Package(name='ab', resources=[a, b])
        Traceback (most recent call last):
        ValidationError: ...
        >>> b.schema.primary_key = ['x', 'y']
        >>> package = Package(name='ab', resources=[a, b])

        SQL Alchemy can sort tables, based on foreign keys,
        in the order in which they need to be loaded into a database.

        >>> metadata = package.to_sql()
        >>> [table.name for table in metadata.sorted_tables]
        ['b', 'a']
    """

    name: String
    title: String | None = None
    description: String | None = None
    version: str | None = None
    keywords: list[String] = []
    homepage: AnyHttpUrl = AnyHttpUrl("https://docs.catalyst.coop/pudl")
    created: dt.datetime = dt.datetime.now(dt.UTC)
    contributors: list[Contributor] = []
    sources: list[DataSource] = []
    licenses: list[License] = []
    resources: StrictList[Resource]
    model_config = ConfigDict(validate_assignment=False)

    @field_validator("resources")
    @classmethod
    def _check_foreign_keys(cls, resources: list[Resource]):
        rnames = [resource.name for resource in resources]
        errors = []
        for resource in resources:
            for foreign_key in resource.schema.foreign_keys:
                rname = foreign_key.reference.resource
                tag = f"[{resource.name} -> {rname}]"
                if rname not in rnames:
                    errors.append(f"{tag}: Reference not found")
                    continue
                reference = resources[rnames.index(rname)]
                if not reference.schema.primary_key:
                    errors.append(f"{tag}: Reference missing primary key")
                    continue
                missing = [
                    x
                    for x in foreign_key.reference.fields
                    if x not in reference.schema.primary_key
                ]
                if missing:
                    errors.append(f"{tag}: Reference primary key missing {missing}")
                    continue
                for fk_field_name, pk_field_name in zip(
                    foreign_key.fields, foreign_key.reference.fields, strict=True
                ):
                    fk_field = resource.get_field(fk_field_name)
                    pk_field = reference.get_field(pk_field_name)
                    if fk_field.type != pk_field.type:
                        errors.append(
                            f"{tag}: {fk_field_name} ({fk_field.type}) and "
                            f"{pk_field_name} ({pk_field.type}) have incompatible "
                            "types"
                        )
                    fk_enum = fk_field.constraints.enum
                    pk_enum = pk_field.constraints.enum
                    if bool(fk_enum) != bool(pk_enum) or (
                        fk_enum and pk_enum and set(fk_enum) != set(pk_enum)
                    ):
                        # DuckDB compares foreign key columns by nominal SQL type,
                        # and an "enum" constraint gets its own named ENUM type
                        # (Field._to_sql_duckdb) -- an enum-constrained column
                        # can't have a FK to (or from) a non-enum or
                        # differently-valued column, even when both are
                        # logically strings from a compatible domain.
                        errors.append(
                            f"{tag}: {fk_field_name} (enum={fk_enum}) and "
                            f"{pk_field_name} (enum={pk_enum}) have incompatible "
                            "enum constraints"
                        )
        if errors:
            raise ValueError(
                format_errors(*errors, title="Foreign keys", pydantic=True)
            )
        return resources

    @staticmethod
    def _compile_from_resources(resources: list[Resource]) -> dict[str, list[Any]]:
        """Compile deduplicated contributors, licenses, keywords, and sources from resources.

        Returns a dict with keys ``contributors``, ``licenses``, ``keywords``, and
        ``sources``, each containing a deduplicated list of values drawn from
        ``resources`` in order of first appearance.
        """
        keys = ("keywords", "contributors", "sources", "licenses")
        return {key: _unique(*[getattr(r, key) for r in resources]) for key in keys}

    @model_validator(mode="after")
    def _populate_from_resources(self: Self):
        """Populate Package attributes from similar deduplicated Resource attributes.

        Resources and Packages share some descriptive attributes. When building a
        Package out of a collection of Resources, we want the Package to reflect the
        union of all the analogous values found in the Resources, but we don't want
        any duplicates. We may also get values directly from the Package inputs.
        """
        compiled = self._compile_from_resources(self.resources)
        redundant = sorted(
            {s.name for s in self.sources} & {s.name for s in compiled["sources"]}
        )
        if redundant:
            raise ValueError(
                f"Package {self.name!r} explicitly lists sources that its resources "
                f"already use: {redundant}. Explicit sources are only for data "
                "sources with no tables in the package, so remove them from the "
                "explicit list (e.g. PUDL_SOURCES_WITHOUT_TABLES)."
            )
        for key, values in compiled.items():
            setattr(self, key, _unique(getattr(self, key), values))
        # Keep the package level sources in a stable, readable order.
        self.sources = sorted(self.sources, key=lambda source: source.name)
        return self

    @classmethod
    @lru_cache
    def from_resource_ids(
        cls,
        resource_ids: tuple[str, ...] = tuple(sorted(RESOURCE_METADATA)),
        resolve_foreign_keys: bool = False,
        excluded_etl_groups: tuple[str, ...] = (),
        included_etl_groups: tuple[str, ...] = (),
        title: str | None = None,
        description: str | None = None,
        version: str | None = None,
        name: str = "pudl",
        extra_source_ids: tuple[str, ...] = (),
    ) -> Package:
        """Construct a collection of Resources from PUDL identifiers (`resource.name`).

        Identify any fields that have foreign key relationships referencing the
        coding tables defined in :mod:`pudl.metadata.codes` and if so, associate the
        coding table's encoder with those columns for later use cleaning them up.

        The result is cached, since we so often need to generate the metadata for
        the full collection of PUDL tables.

        Args:
            resource_ids: Resource PUDL identifiers (`resource.name`). Needs to
                be a Tuple so that the set of identifiers is hashable, allowing
                return value caching through lru_cache.
            resolve_foreign_keys: Whether to add resources as needed based on
                foreign keys.
            excluded_etl_groups: Collection of ETL groups used to filter resources
                out of Package.
            included_etl_groups: Collection of ETL groups used to filter resources
                in Package.
            title: Human-readable title for the package.
            description: Human-readable description of the package.
            version: Version string for the package.
            name: Name of the datapackage.
            extra_source_ids: Data source IDs (keys of
                :py:const:`pudl.metadata.sources.SOURCES`) to list in the package
                level ``sources`` in addition to those compiled from the resources,
                e.g. sources that are part of PUDL but have no tables yet. Needs to
                be a tuple so that it is hashable for ``lru_cache``.
        """
        extra_sources = Package._extra_source_dicts(extra_source_ids)
        if isinstance(excluded_etl_groups, str) or isinstance(included_etl_groups, str):
            raise TypeError(
                "ETL groups must be a collection of names, not a single string."
            )

        resources = [Resource.dict_from_id(x) for x in resource_ids]
        if resolve_foreign_keys:
            # Add missing resources based on foreign keys
            names = list(resource_ids)
            i = 0
            while i < len(resources):
                for resource in resources[i:]:
                    for key in resource["schema"].get("foreign_keys", []):
                        name = key.get("reference", {}).get("resource")
                        if name and name not in names:
                            names.append(name)
                i = len(resources)
                if len(names) > i:
                    resources += [Resource.dict_from_id(x) for x in names[i:]]

        if excluded_etl_groups:
            resources = [
                resource
                for resource in resources
                if resource["etl_group"] not in excluded_etl_groups
            ]

        if included_etl_groups:
            resources = [
                resource
                for resource in resources
                if resource["etl_group"] in included_etl_groups
            ]

        return cls(
            name=name,
            title=title,
            description=description,
            version=version,
            sources=extra_sources,
            resources=resources,
        )

    @staticmethod
    def _extra_source_dicts(source_ids: Iterable[str]) -> list[dict]:
        """Look up explicitly requested data sources, rejecting unknown IDs."""
        unknown = [x for x in source_ids if x not in SOURCES]
        if unknown:
            raise ValueError(f"Unknown data source IDs: {unknown}")
        return [DataSource.dict_from_id(x, sources=SOURCES) for x in source_ids]

    @staticmethod
    def get_etl_group_tables(
        etl_group: str,
    ) -> tuple[str]:
        """Get a sorted tuple of table names for an etl_group.

        Args:
            etl_group: the etl_group key.

        Returns:
            A sorted tuple of table names for the etl_group.
        """
        resource_ids = tuple(
            sorted(
                (k for k, v in RESOURCE_METADATA.items() if v["etl_group"] == etl_group)
            )
        )
        if not resource_ids:
            raise ValueError(f"There are no resources for ETL group: {etl_group}.")

        return resource_ids

    def get_resource(self, name: str) -> Resource:
        """Return the resource with the given name if it is in the Package."""
        names = [resource.name for resource in self.resources]
        if name not in names:
            raise ValueError(
                f"Unknown resource {name!r} is not part of the {self.name!r} data package."
            )
        return self.resources[names.index(name)]

    def to_rst(self, docs_dir: DirectoryPath, path: Path | None) -> None:
        """Output to an RST file."""
        template = _get_jinja_environment(docs_dir).get_template("package.rst.jinja")
        rendered = template.render(package=self)
        if path:
            Path(path).write_text(rendered)
        else:
            sys.stdout.write(rendered)

    def to_sql(
        self,
        dialect: Literal["sqlite", "duckdb"] = "sqlite",
        check_types: bool = True,
        check_values: bool = True,
        include_foreign_keys: bool = True,
    ) -> sa.MetaData:
        """Return equivalent SQL MetaData.

        Args:
            dialect: passed through to each resource's :meth:`Resource.to_sql`.
            check_types: passed through to each resource's :meth:`Resource.to_sql`.
            check_values: passed through to each resource's :meth:`Resource.to_sql`.
            include_foreign_keys: passed through to each resource's
                :meth:`Resource.to_sql`.
        """
        metadata = sa.MetaData(
            naming_convention={
                "ix": "ix_%(column_0_label)s",
                "uq": "uq_%(table_name)s_%(column_0_name)s",
                "ck": "ck_%(table_name)s_%(constraint_name)s",
                "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
                "pk": "pk_%(table_name)s",
            }
        )
        for resource in self.resources:
            if resource.create_database_schema:
                _ = resource.to_sql(
                    metadata,
                    dialect=dialect,
                    check_types=check_types,
                    check_values=check_values,
                    include_foreign_keys=include_foreign_keys,
                )
        return metadata

    def get_sorted_resources(self) -> StrictList[Resource]:
        """Get a list of sorted Resources.

        Currently Resources are listed in reverse alphabetical order based on their name
        which results in the following order to promote output tables to users and push
        intermediate tables to the bottom of the docs: output, core, intermediate. In
        the future we might want to have more fine grain control over how Resources are
        sorted.

        Returns:
            A sorted list of resources.
        """
        resources = self.resources

        def sort_resource_names(resource: Resource):
            pattern = re.compile(r"^(_out_|out_|core_)")

            matches = pattern.findall(resource.name)
            prefix = matches[0] if matches else ""

            prefix_order = {"out_": 1, "core_": 2, "_out_": 3}
            return prefix_order.get(prefix, float("inf"))

        return sorted(resources, key=sort_resource_names, reverse=False)

    @cached_property
    def encoders(self) -> dict[SnakeCase, Encoder]:
        """Compile a mapping of field names to their encoders, if they exist.

        This dictionary will be used many times, so it makes sense to build it once
        when the Package is instantiated so it can be reused.
        """
        encoded_fields = [
            field
            for res in self.resources
            for field in res.schema.fields
            if field.encoder
        ]
        encoders: dict[SnakeCase, Encoder] = {}
        for field in encoded_fields:
            encoder = field.encoder
            assert encoder is not None  # Guaranteed by the filter above
            if field.name not in encoders:
                encoders[field.name] = encoder
            else:
                # We have a field which shows up in multiple tables, and we want to
                # verify that the encoders are the same across all of them.
                pd.testing.assert_frame_equal(encoders[field.name].df, encoder.df)
                assert encoders[field.name].code_fixes == encoder.code_fixes
                assert encoders[field.name].ignored_codes == encoder.ignored_codes
        return encoders

    def encode(self, df: pd.DataFrame) -> pd.DataFrame:
        """Clean up all coded columns in a dataframe based on PUDL coding tables.

        Args:
            df: DataFrame whose code columns are being cleaned up.

        Returns:
            A dataframe with clean code columns.
        """
        encoded_df = df.copy(deep=False)
        for col in encoded_df.columns:
            if col in self.encoders:
                encoded_df[col] = self.encoders[col].encode(
                    encoded_df[col], dtype=Field.from_id(col).to_pandas_dtype()
                )
        return encoded_df

    def to_frictionless(
        self,
    ) -> frictionless.Package:
        """Convert to a Frictionless Datapackage.

        The datapackage describes every resource in this package. Its contributors,
        licenses and keywords are compiled from just those resources, so a package like
        ``ferceqr``, which is distributed separately from the rest of PUDL, gets an
        independent descriptor that lists only what it uses. Its sources are
        :attr:`sources`: those compiled from the resources plus any listed explicitly
        when the package was built (see ``extra_source_ids`` in
        :meth:`from_resource_ids`).
        """
        pudl_resources = list(self.resources)
        compiled = self._compile_from_resources(pudl_resources)

        package = frictionless.Package(
            name=self.name,
            title=self.title,
            description=self.description,
            version=self.version,
            homepage=str(self.homepage),
            contributors=[
                c.model_dump(mode="json", exclude_none=True)
                for c in compiled["contributors"]
            ],
            licenses=[
                lic.model_dump(mode="json", exclude_none=True)
                for lic in compiled["licenses"]
            ],
            keywords=list(compiled["keywords"]),
            resources=[r.to_frictionless() for r in pudl_resources],
            sources=[s.to_frictionless() for s in self.sources],
        )
        package.custom["$schema"] = (
            "https://datapackage.org/profiles/2.0/datapackage.json"
        )
        package.custom["unit_registry"] = unit_registry_to_frictionless()
        return package


FERCEQR_PACKAGE = Package.from_resource_ids(
    name="ferceqr",
    title="The Public Utility Data Liberation Project (PUDL) FERC EQR Data",
    version=_get_version("catalystcoop.pudl"),
    description=(
        "PUDL is a data processing pipeline created by Catalyst Cooperative that "
        "cleans, integrates, and standardizes some of the most widely used public "
        "energy datasets in the US. The data serve researchers, activists, "
        "journalists, and policy makers that might not have the technical expertise "
        "to access it in its raw form, the time to clean and prepare the data for "
        "bulk analysis, or the means to purchase it from existing commercial "
        "providers. FERC EQR data is included in PUDL, but handled and distributed "
        "separately due to its scale."
    ),
    included_etl_groups=("ferceqr",),
)


PUDL_SOURCES_WITHOUT_TABLES: tuple[str, ...] = (
    "eia757a",
    "epacampdfacility",
    "ferc2",
    "ferc6",
    "ferc60",
)
"""Data sources that are part of PUDL but have no tables in the PUDL package (yet).

They are listed explicitly in the package level ``sources`` so that downstream
consumers of the metadata still learn about them. ``ferceqr`` is deliberately absent:
it is distributed as its own package.
"""

PUDL_PACKAGE = Package.from_resource_ids(
    title="The Public Utility Data Liberation Project (PUDL)",
    version=_get_version("catalystcoop.pudl"),
    description=(
        "PUDL is a data processing pipeline created by Catalyst Cooperative that "
        "cleans, integrates, and standardizes some of the most widely used public "
        "energy datasets in the US. The data serve researchers, activists, "
        "journalists, and policy makers that might not have the technical expertise "
        "to access it in its raw form, the time to clean and prepare the data for "
        "bulk analysis, or the means to purchase it from existing commercial "
        "providers."
    ),
    excluded_etl_groups=("ferceqr",),
    extra_source_ids=PUDL_SOURCES_WITHOUT_TABLES,
)
"""Define a global PUDL package object for use across the entire codebase.

This needs to happen after the definition of the Package class above, and it is used in
some of the class definitions below, but having it defined in the middle of this module
is kind of obscure, so it is imported in the __init__.py for this subpackage and then
imported in other modules from that more prominent location.
"""

DATAPACKAGES: dict[str, Package] = {
    PUDL_PACKAGE.name: PUDL_PACKAGE,
    FERCEQR_PACKAGE.name: FERCEQR_PACKAGE,
}
"""Registry of every datapackage PUDL distributes, keyed by package name.

This is the single source of truth for which packages exist. Code that needs to see
all of the tables, rather than the tables of one particular package, should go through
this registry (or :func:`all_resources` / :func:`find_resource`) instead of naming
individual packages, so that adding a package cannot leave a consumer behind.

A resource may appear in more than one package. Nothing here assumes the packages are
disjoint: lookups return the first match in registry order, and listings are
deduplicated by resource name. A resource's definition comes from ``RESOURCE_METADATA``
and does not depend on the package that contains it.
"""


def all_resources() -> list[Resource]:
    """Return every resource in any registered datapackage, unique by name.

    Resources are listed in registry order, then in package order. A resource that
    appears in several packages is listed once, using its first occurrence.
    """
    unique: dict[str, Resource] = {}
    for package in DATAPACKAGES.values():
        for resource in package.resources:
            unique.setdefault(resource.name, resource)
    return list(unique.values())


def find_resource(name: str) -> Resource:
    """Return the named resource from the first registered package containing it.

    Use this when you have a resource name but don't know which package it belongs to.
    Code that is specific to one package, like building the PUDL SQLite database,
    should keep using that package directly.

    Raises:
        ValueError: if no registered datapackage contains the resource.
    """
    for package in DATAPACKAGES.values():
        try:
            return package.get_resource(name)
        except ValueError:
            continue
    raise ValueError(
        f"Unknown resource {name!r} is not part of any registered data package "
        f"({', '.join(DATAPACKAGES)})."
    )


class CodeMetadata(PudlMeta):
    """A list of Encoders for standardizing and documenting categorical codes.

    Used to export static coding metadata to PUDL documentation automatically
    """

    encoder_list: list[Encoder] = []

    @classmethod
    def from_code_ids(cls, code_ids: Iterable[str]) -> CodeMetadata:
        """Construct a list of encoders from code dictionaries.

        Args:
            code_ids: A list of Code PUDL identifiers, keys to entries in the
                CODE_METADATA dictionary.
        """
        encoder_list = []
        for name in code_ids:
            if name in CODE_METADATA:
                encoder_list.append(Encoder.from_code_id(name))
        return cls(encoder_list=encoder_list)

    def to_rst(
        self, top_dir: DirectoryPath, csv_subdir: DirectoryPath, rst_path: str
    ) -> None:
        """Iterate through encoders and output to an RST file."""
        with Path(rst_path).open("w") as f:
            for idx, encoder in enumerate(self.encoder_list):
                header = idx == 0
                rendered = encoder.to_rst(
                    top_dir=top_dir, csv_subdir=csv_subdir, is_header=header
                )
                f.write(rendered)
