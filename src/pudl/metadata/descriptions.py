"""Mechanisms and constants for setting standard resource descriptions."""

import re
from collections import namedtuple
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Self

import pandas as pd
from pydantic import BaseModel, ConfigDict, model_validator

from pudl import PUDL_DBT_PATH
from pudl.metadata.sources import SOURCES
from pudl.metadata.warnings import USAGE_WARNINGS

LAYER_DESCRIPTIONS: dict = {
    "raw": (
        "Data has been extracted from original format, columns have been renamed for "
        "consistency, and multiple reporting periods have been concatenated, but no "
        "transformations or cleaning have been applied."
    ),
    "_core": (
        "Data has been cleaned but not tidied/normalized. Published only "
        "temporarily and may be removed without notice."
    ),
    "core": (
        "Data has been cleaned and organized into well-modeled tables that serve as "
        "building blocks for downstream wide tables and analyses."
    ),
    "out": (
        "Data has been expanded into a wide/denormalized format, with IDs and codes "
        "accompanied by human-readable names and descriptions."
    ),
    "out_narrow": (
        # this is a pseudo layer that does not appear in table names, but
        # allows us to accurately describe the few out tables that remain in
        # normalized format.
        "Data is ready for use in analyses, but for practical reasons has not been "
        "denormalized and remains in narrow format."
    ),
    "test": (
        "Only used in unit and integration testing; not intended for public "
        "consumption."
    ),
}
"""Standard descriptive text to appear in the Processing section of resource descriptions."""

# TODO: add link to https://docs.catalyst.coop/pudl/en/latest/data_sources/{datasource_name}.html
# if we have a data_sources page for it.
SOURCE_DESCRIPTIONS: dict = {
    source_name: SOURCES[source_name]["title"] for source_name in SOURCES
} | {
    "eia": "EIA -- Mix of multiple EIA Forms",
    "epa": "EPA -- Mix of multiple EPA sources",
    "ferc": "FERC -- Mix of multiple FERC Forms",
    "ferc1_xbrl": "FERC 1 XBRL -- Post-2021 years of Annual Report of Major Electric Utilities",
    "ferc1_dbf": "FERC 1 DBF -- Pre-2021 years of Annual Report of Major Electric Utilities",
    "rus": "RUS -- Mix of multiple RUS forms",
}
"""Standard descriptive text to appear in the Source section of resource descriptions."""


TableTypeFragments = namedtuple("TableTypeFragments", "subject conjunction")
TABLE_TYPE_FRAGMENTS: dict[str, TableTypeFragments] = {
    "assn": TableTypeFragments("Association table", "providing connections between"),
    "changelog": TableTypeFragments("Changelog table", "tracking changes in"),
    "codes": TableTypeFragments(
        "Code table containing descriptions of categorical codes", "for"
    ),
    "entity": TableTypeFragments("Entity table containing static information", "about"),
    "scd": TableTypeFragments(
        "Slowly changing dimension (SCD) table", "describing attributes of"
    ),
    "timeseries": TableTypeFragments("time series", "of"),
    "forensics": TableTypeFragments("Forensic table", "of"),
}
"""Standard descriptive text to appear in the Summary (first line) of resource descriptions.

These are split into fragments to permit some resources to do without any additional descriptive text beyond the basic table type.
Such resources should not provide
[`additional_summary_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text],
and the system will apply only the first fragment here. If a resource provides
[`additional_summary_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text],
the system will apply both fragments from the corresponding `table_type_fragments`
entry, so that the summary starts with standardized text but finishes with more specific
information.

Examples:
    * Rendered summary: "Association table"

        * resource name: `[layer]_[source]__assn_[slug]`
        * [`additional_summary_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text]: not specified

    * Rendered summary: "Association table providing connections between cats and Catalysters."

        * resource name: `[layer]_[source]__assn_[slug]`
        * [`additional_summary_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text]: "cats and Catalysters."
"""
NONE_TABLETYPE_FRAGMENTS = TableTypeFragments(None, None)

TIMESERIES_RESOLUTION_FRAGMENTS: dict = {
    "quarterly": "Quarterly",
    "yearly": "Annual",
    "monthly": "Monthly",
    "hourly": "Hourly",
}
"""More standard descriptive text to appear in the Summary (first line) of resource descriptions, for timeseries resources."""


def half_year_offset(partition: str, offset: int) -> str:
    """Offset a half_year partition by the specified number of half_years."""
    yr, _, half = partition.partition("half")
    shifted = pd.Timestamp(
        year=int(yr), month=(int(half) - 1) * 6 + 1, day=1
    ) + pd.DateOffset(months=offset * 6)
    return f"{shifted.year}half{shifted.month / 6 + 1:.0f}"


PARTITION_OFFSETS: dict[str, Callable] = {
    "years": lambda partition, offset: str(
        pd.Period(pd.Timestamp(partition) + pd.DateOffset(years=offset), freq="Y")
    ).lower(),
    "year_quarters": lambda partition, offset: str(
        pd.Period(pd.Timestamp(partition) + pd.DateOffset(months=offset * 3), freq="Q")
    ).lower(),
    "half_years": half_year_offset,
    "year_months": lambda partition, offset: str(
        pd.Period(pd.Timestamp(partition) + pd.DateOffset(months=offset), freq="M")
    ).lower(),
}
"""Lookup table for computing offsets of temporal partitions.

Maps each partition key to a function that, given a partition (2026, 2026q3,
2026half1, 2026-07) and an integer offset, returns the partition `offset`
partition-units away from the input partition."""


# [jul 2025 kmm] This is a mirror of pudl.metadata.PudlMeta, which can't be included here because it creates a circular import.
# Collecting all the description mechanisms in one file seemed more important than a few lines of duplication, but if
# PudlMeta changes, we may wish to apply the same change here.
class DescriptionMeta(BaseModel):
    """A base model that configures some options for PUDL description classes."""

    model_config = ConfigDict(
        extra="forbid",
        validate_default=True,
        validate_assignment=True,
    )


class ResourceTrait(DescriptionMeta):
    """Keeps the categorical information for one facet of a resource together with its prose description.

    * type - the category code; one of the keys from the dictionaries above
    * description - the text which will be included in the resource description block. This could be
      one of the values from the dictionaries above, or a more complex string composed of multiple
      pieces of standardized and manually-provided text.
    """

    type: str
    """Category code for this aspect of the resource.

    Primarily used for debugging descriptions; not shown to users."""
    description: str
    """Text to be included in the rendered resource description."""


# [jul 2025 kmm] it feels like this should already exist somewhere but all I found were terrible Python Golf one-liners
def first_non_none(*args: Any) -> Any:
    """Return the first argument which is not None.

    Useful when you have multiple candidates for a value, some of which are preferred but rarely available.
    Call with candidates in order of descending preference, and you'll get the most-preferred value available.

    Returns None only if no such argument is found.
    """
    for x in args:
        if x is not None:
            return x
    return None


@dataclass
class ResolvedResourceDescription:
    """The fully-resolved components of a resource description.

    This class stores the different components of a resource description, as computed by
    [`ResourceDescriptionBuilder`][pudl.metadata.descriptions.ResourceDescriptionBuilder].

    There are seven description components:

    * summary
    * availability
    * layer
    * source
    * primary_key
    * details
    * usage_warnings

    Each takes the form of a [`ResourceTrait`][pudl.metadata.descriptions.ResourceTrait]
    (or list of [`ResourceTrait`][pudl.metadata.descriptions.ResourceTrait], in the case
    of usage_warnings), which include the description text along with any
    types/categories extracted along the way.

    This object serves as the input to the resource_description template, which assembles the components into a static text block
    appropriate for including in a data dictionary, datapackage export, or sqlachemy operation.
    """

    resource_id: str
    summary: ResourceTrait
    availability: ResourceTrait
    layer: ResourceTrait
    source: ResourceTrait
    primary_key: ResourceTrait
    details: ResourceTrait
    usage_warnings: list[ResourceTrait]

    def summarize(self) -> str:
        """Show all computed description components, including type/category information.

        This is suitable for low-overhead previews and debugging.
        """
        return f"""
{self.resource_id}
     Summary [{self.summary.type}]: {self.summary.description}
Availability [{self.availability.type}]: {self.availability.description}
       Layer [{self.layer.type}]: {self.layer.description}
      Source [{self.source.type}]: {self.source.description}
          PK [{self.primary_key.type}]: {self.primary_key.description}
    Warnings [{len(self.usage_warnings)}]:{"\n\t".join([""] + [f"{uw.type} - {uw.description}" for uw in self.usage_warnings])}
     Details [{self.details.type}]:
{self.details.description}
"""

    def jinja_render(self, jinja_environment):
        """Render all description components into the full static description text block using the resource_description template."""
        return (
            jinja_environment.get_template("resource_description.md.jinja").render(
                descriptions=self
            )
        ).strip()


def component(
    fn: Callable[..., ResourceTrait | list[ResourceTrait]],
) -> Callable[..., ResourceTrait | list[ResourceTrait]]:
    """Decorator for functions which resolve a description component."""
    fn.__is_component = True  # type: ignore[missing-attribute]
    return fn


class ResourceDescriptionBuilder:
    r"""Generate the static text of a resource description from its decomposed parts.

    Information for deciding what descriptive text to display in a resource description comes from several places:

    * The resource metadata dictionary, containing manually-specified description codes and text in the "description" section
    * [`ResourceNameComponents`][pudl.metadata.descriptions.ResourceNameComponents],
      which automatically extracts appropriate description codes from the resource id
    * The \*_descriptions and \*_fragments dictionaries in this file, which set standardized text for each code
    * Some limited logic in this class which detects automatic usage warnings and primary key information

    In order to keep manually-specified and -maintained components to a minimum, most keys in the
    resource metadata dictionary's description section are optional. Keys which have not been manually specified are filled
    in using
    [`ResourceNameComponents`][pudl.metadata.descriptions.ResourceNameComponents] or
    left blank. See
    [`PudlDescriptionComponents`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents]
    for complete documentation on manually-specifiable keys.

    This class computes "final" description components from all available inputs, and
    outputs a
    [`ResolvedResourceDescription`][pudl.metadata.descriptions.ResolvedResourceDescription]
    which may be rendered in one or more ways.
    """

    def __init__(self, resource_id: str, settings: dict):
        """Create a new builder for a resource description.

        Args:
            resource_id: a snake-case string uniquely identifying the resource; aka the table name.
            settings: a dictionary of resource metadata, usually obtained as a
                [`PudlResourceDescriptor`][pudl.metadata.classes.PudlResourceDescriptor]
                model dump.
        """
        self.resource_id = resource_id
        self.defaults = ResourceNameComponents(name=resource_id)

        # make a copy and move all the description keys up a level
        settings = dict(settings)
        if isinstance(settings.get("description"), dict):
            settings = settings | settings["description"]
        self.settings = settings

        self.components = [
            name
            for name in dir(self)
            if getattr(getattr(self, name), "__is_component", False)
        ]

    def build(self):
        """Compute and store all description components from manually-specified settings and automatic sources."""
        return ResolvedResourceDescription(
            self.resource_id,
            **{
                name: getattr(self, name)(self.settings, self.defaults)
                for name in self.components
            },
        )

    @staticmethod
    def offset_source_availability(source, offset: int) -> str | None:
        """Compute an availability date from the most recent available partition for a DataSource, offset by some number of partition-length units."""
        availability = max(source.get_temporal_partitions() or [None])
        if availability is None:
            # source availability isn't temporal so we don't care about it for offset purposes
            return availability
        availability = str(availability)
        if offset == 0:
            # we're not offsetting the source availability
            return availability
        for partition_key in source.working_partitions:
            if partition_key in PARTITION_OFFSETS:
                return PARTITION_OFFSETS[partition_key](availability, offset)
        # we don't have an offset function configured for this key
        raise AssertionError(
            f"Need to offset temporal availability ({availability}) from {source.name} but couldn't find a partition key we know how to offset"
        )

    @staticmethod
    def compute_rowcounts_availability(resource_id) -> str | None:
        """Compute an availability date from the most recent available partition for a resource, according to the row counts file."""
        rowcount_partition_lookups = (
            pd.read_csv(
                PUDL_DBT_PATH / "seeds" / "etl_full_row_counts.csv",
                # Row count partitions are either integer years (e.g. 2020)
                # or year-quarter strings (e.g. 2020q1). Keep them as strings so we can
                # compare them consistently within a resource_id.
                dtype={"partition": "string", "table_name": "string"},
            )
            .set_index("table_name")
            .loc[resource_id:resource_id]
            .dropna()
            .partition
        )
        if rowcount_partition_lookups.shape[0] > 0:
            return str(rowcount_partition_lookups.max())
        return None

    @component
    def summary(self, settings, defaults: ResourceNameComponents) -> ResourceTrait:
        """Compute the summary component (first line) of the resource description.

        The summary is standardized based on table type, and if the table type is timeseries, the timeseries resolution.
        Any
        [`additional_summary_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text],
        if present, is included after the standard text for the timeseries resolution
        and table type. If the timeseries resolution and table type aren't set manually
        and can't be auto detected, fall back to the
        [`additional_summary_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_summary_text]
        key and use it as a complete sentence instead of just a predicate fragment.
        """
        timeseries_resolution_code = first_non_none(
            settings.get("timeseries_resolution_code"),
            defaults.timeseries_resolution_code,
        )
        table_type_code = first_non_none(
            settings.get("table_type_code"), defaults.table_type_code
        )
        additional_summary_text = settings.get("additional_summary_text")
        # permit a none tabletype for weirdos like core_ferc714__respondent_id
        type_fragments = TABLE_TYPE_FRAGMENTS.get(
            table_type_code, NONE_TABLETYPE_FRAGMENTS
        )

        # assemble the parts of the summary description in display order.
        # any or all of these may be none, depending on the resource name and manually specified information.
        components = [
            TIMESERIES_RESOLUTION_FRAGMENTS.get(timeseries_resolution_code),
            type_fragments.subject,
        ]

        # only include the conjunction fragment for the table type if there's manually-specified text to go after it.
        # conjunction may be none, depending on the resource name.
        if additional_summary_text is not None:
            components.extend(
                [
                    type_fragments.conjunction,
                    additional_summary_text,
                ]
            )

        return ResourceTrait(
            type=f"{table_type_code}[{timeseries_resolution_code}]",
            # glue all the component parts into a single string, skipping any missing bits.
            description=" ".join(c for c in components if c is not None),
        )

    @component
    def availability(self, settings, defaults) -> ResourceTrait:
        """Compute the availability component of the resource description.

        If
        [`availability_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.availability_text]
        was set manually, use that.

        If the table has temporal partitions in the dbt row counts file, use the
        most recent row counts partition.

        If the table has exactly one source, and that source has temporal
        partitions, use the most recent source partition, optionally offset by
        [`availability_offset`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.availability_offset].

        Otherwise, use "Unknown" and set
        [`ResourceTrait.type`][pudl.metadata.descriptions.ResourceTrait.type]=`False` to
        permit display logics to hide this component.
        """
        # go ahead and compute all of these; there are never more than 3
        source_availabilities = [
            ResourceDescriptionBuilder.offset_source_availability(
                source, settings.get("availability_offset", 0)
            )
            for source in settings.get("sources")
        ]
        most_recent_data = first_non_none(
            settings.get("availability_text"),
            # first fallback: use row counts file
            ResourceDescriptionBuilder.compute_rowcounts_availability(self.resource_id),
            # second fallback: use source partitions, but only if there's only one source
            source_availabilities[0]
            if (
                (len(source_availabilities) == 1)
                and source_availabilities[0] is not None
            )
            else None,
            "Unknown",
        )
        # the availability ResourceTrait uses a boolean type: True if present, False otherwise.
        # this lets us condition display of the availability component on the type.
        return ResourceTrait(
            type=str(most_recent_data != "Unknown"), description=most_recent_data
        )

    def _generic_component(
        self,
        attr: str,
        lookup: dict[str, str],
        settings: dict,
        defaults: ResourceNameComponents,
    ):
        """Compute a generic component of the resource description.

        This function applies to any component whose computation is a straightforward cascade:

        1. Use the manually-specified category code
        2. If that's not available, use the auto-extracted category code
        3. Fetch the standard text for the computed category code
        4. Follow up with any additional manually-specified description text

        Args:
            attr: name of the key (exclude the _code suffix) for the category code for
                this component (shared with
                [`ResourceNameComponents`][pudl.metadata.descriptions.ResourceNameComponents])
            lookup: dictionary containing the mapping from the category code to the corresponding display text
            settings: a dictionary of resource metadata, lightly-processed by the constructor to make description keys easier to access
            defaults: a
                [`ResourceNameComponents`][pudl.metadata.descriptions.ResourceNameComponents]
                instance for this resource, containing the default category codes as
                extracted from the resource id
        """
        attr_value = first_non_none(
            settings.get(f"{attr}_code"), getattr(defaults, f"{attr}_code")
        )

        # assemble the parts of the component description in display order.
        # any or all of these may be none, depending on the resource name and manually specified information.
        components = [lookup.get(attr_value), settings.get(f"additional_{attr}_text")]
        return ResourceTrait(
            type=attr_value,
            # glue all the component parts into a single string, skipping any missing bits.
            description=" ".join(c for c in components if c is not None),
        )

    @component
    def layer(self, settings, defaults):
        """Compute the processing layer component of the resource description."""
        if (  # use narrow variant for hourly output tables
            defaults.layer_code == "out"
            and defaults.timeseries_resolution_code == "hourly"
        ):
            settings["layer_code"] = first_non_none(  # keep any manual overrides
                settings.get("layer_code"), "out_narrow"
            )

        return self._generic_component("layer", LAYER_DESCRIPTIONS, settings, defaults)

    @component
    def source(self, settings, defaults):
        """Compute the data source component of the resource description."""
        return self._generic_component(
            "source", SOURCE_DESCRIPTIONS, settings, defaults
        )

    @component
    def primary_key(self, settings, defaults):
        """Compute the primary key component of the resource description.

        If a primary key is available in the resource schema, include a list of the primary key columns.

        If a primary key is not available, include standardized text and any manually-specified description
        text from
        [`additional_primary_key_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_primary_key_text]
        for what each row contains and perhaps why a primary key is not appropriate for
        the resource.

        If the primary key is available, *and*
        [`additional_primary_key_text`][pudl.metadata.classes.PudlResourceDescriptor.PudlDescriptionComponents.additional_primary_key_text]
        is specified, the manually-specified text will be placed after the primary key
        listing.
        """
        has_primary_key = (
            "primary_key" in settings.get("schema", {})
            and len(settings["schema"]["primary_key"]) > 0
        )

        # assemble the parts of the pk description in display order.
        # the last part may be none.
        components = [
            ", ".join(settings["schema"]["primary_key"])
            if has_primary_key
            else "This table has no primary key.",
            settings.get("additional_primary_key_text"),
        ]
        return ResourceTrait(
            type=str(has_primary_key),
            # glue all the component parts into a single string, skipping any missing bits.
            description=" ".join(c for c in components if c is not None),
        )

    @component
    def details(self, settings, defaults):
        """Compute the details component of the resource description.

        There is no standardized text for this component, and manually specifying it is optional.
        """
        # TODO: remove this handling after migration is complete
        # temporary description->description_details passthrough for legacy description text
        if isinstance(settings.get("description"), str):
            settings["additional_details_text"] = settings["description"]
        # end TODO: remove

        # the additional-details ResourceTrait uses a boolean type: True if present, False otherwise.
        # this lets us condition display of the additional-details component on the type.
        return ResourceTrait(
            type=str(settings.get("additional_details_text") is not None),
            description=first_non_none(settings.get("additional_details_text"), ""),
        )

    @component
    def usage_warnings(self, settings, defaults):
        """Combine manually-provided warnings and automatically-detected warnings for the requested resource.

        We automatically detect and include the following usage warnings:

        * multiple_inputs - for all resources that specify more than one source_id as part of their toplevel metadata (not description.source, that's meant to be more summative)
        * ferc_is_hard - for all resources that include the string "ferc" in the resource id
        """
        usage_warnings = list(first_non_none(settings.get("usage_warnings"), []))
        if len(settings["sources"]) > 1:
            usage_warnings.append("multiple_inputs")
        if "ferc" in self.resource_id:
            usage_warnings.append("ferc_is_hard")
        return [
            ResourceTrait(type=uw, description=USAGE_WARNINGS[uw].description)
            if isinstance(uw, str)
            else ResourceTrait(**uw)
            for uw in usage_warnings
        ]


class ResourceNameComponents(DescriptionMeta):
    """Extract basic information from the name of a resource."""

    name: str
    """Resource name (aka table name)."""

    # define match groups for the different parts of a resource name
    layer_options: str = "|".join(LAYER_DESCRIPTIONS.keys())
    source_options: str = "|".join(SOURCE_DESCRIPTIONS.keys())
    timeseries_resolution_options: str = "|".join(
        TIMESERIES_RESOLUTION_FRAGMENTS.keys()
    )
    table_type_options: str = "|".join(TABLE_TYPE_FRAGMENTS.keys())

    resource_name_pattern: str = rf"^(?P<layer>{layer_options})_(?P<source>{source_options})__(?P<timeseries_resolution>{timeseries_resolution_options}|)(?:_|)(?P<table_type>{table_type_options}|)(?:_|)(?:_|)(?P<slug>.*)$"

    _match: re.Match[str] | None = None

    @property
    def match(self) -> re.Match[str]:
        """Return the regex match for the resource name."""
        assert self._match is not None, "table_name_check should have set this."
        return self._match

    @property
    def layer_code(self):
        """Layer extracted from resource name."""
        return self.match.group("layer")

    @property
    def source_code(self):
        """Source extracted from resource name."""
        return self.match.group("source")

    @property
    def table_type_code(self):
        """Table type extracted from resource name."""
        if tt := self.match.group("table_type"):
            return tt
        if self.match.group("timeseries_resolution"):
            return "timeseries"
        return None

    @property
    def timeseries_resolution_code(self):
        """Timeseries resolution extracted from resource name."""
        return self.match.group("timeseries_resolution")

    @property
    def slug_text(self):
        """Slug extracted from resource name.

        Possible use case: extract what is being associated from an assn table.
        """
        return self.match.group("slug")

    @model_validator(mode="after")
    def table_name_check(self: Self):
        """Check the expected pattern of the resource name."""
        match = re.match(self.resource_name_pattern, self.name)
        if match is None:  # pragma: no cover
            raise ValueError(
                f"Resource name not formatted as expected. Resource name found: {self.name}.\nExpected resource name pattern: {self.resource_name_pattern}"
            )
        self._match = match
        return self
