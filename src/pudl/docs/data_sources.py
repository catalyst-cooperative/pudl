"""Generate the data source pages."""

import sys
from pathlib import Path

import pudl.logging_helpers
from pudl import PUDL_DOCS_PATH
from pudl.docs.templates import get_environment
from pudl.metadata.classes import DataSource, Resource, all_resources
from pudl.metadata.ferc import load_compiled_metadata
from pudl.workspace.datastore import Datastore
from pudl.workspace.setup import PudlPaths

logger = pudl.logging_helpers.get_logger(__name__)

# When adding a new data source add it here and ALSO in pyproject.toml in the
# docs-clean pixi task so generated files are removed.
INCLUDED_SOURCES = [
    "pudl",
    "censusdp1tract",
    "censuspep",
    "eiaapi",
    "eia176",
    "eia191",
    "eia860",
    "eia861",
    "eia923",
    "eia930",
    "eiaaeo",
    "ferc1",
    "ferc2",
    "ferc6",
    "ferc60",
    "ferc714",
    "ferceqr",
    "ferccid",
    "epacems",
    "epamats",
    "epacamd_eia",
    "phmsagas",
    "rus12",
    "rus7",
    "sec10k",
    "gridpathratoolkit",
    "nrelatb",
    "vcerare",
]


# Data sources that don't get their own page, mapped to the page they appear on.
# EIA-860M is archived separately because it's updated monthly, but it's the same form.
SOURCE_PAGES = {"eia860m": "eia860"}

# Table name prefix -> heading for that processing stage, in display order.
TABLE_STAGES = {
    "core_": "Core tables",
    "out_": "Output tables",
    "_core_": "Pre-core tables",
}


def _source_resource_groups(
    name: str, resources: list[Resource]
) -> dict[str, list[Resource]]:
    """Group the tables derived from a data source by processing stage."""
    groups: dict[str, list[Resource]] = {stage: [] for stage in TABLE_STAGES.values()}
    for res in sorted(resources, key=lambda r: r.name):
        if name not in {SOURCE_PAGES.get(src.name, src.name) for src in res.sources}:
            continue
        for prefix, stage in TABLE_STAGES.items():
            if res.name.startswith(prefix):
                groups[stage].append(res)
                break
        else:
            raise ValueError(f"Table {res.name} is not core_, out_ or _core_.")
    return groups


def data_source_page_paths(docs_dir: Path = PUDL_DOCS_PATH) -> list[Path]:
    """Return the paths of all generated data source pages."""
    return [docs_dir / "data_sources" / f"{name}.rst" for name in INCLUDED_SOURCES]


def data_source_to_rst(
    source: DataSource,
    docs_dir: Path,
    resource_groups: dict[str, list[Resource]],
    output_path: str | None = None,
    datastore: Datastore | None = None,
) -> None:
    """Output a representation of the data source in RST for documentation.

    Args:
        source: The data source to describe.
        docs_dir: Root of the documentation source tree.
        resource_groups: Tables derived from this data source, keyed by processing
            stage heading (e.g. core, output), in the order they should appear.
            Empty groups are omitted from the page.
        output_path: Where to write the RST. Defaults to stdout.
        datastore: Datastore to read source archive metadata from.
    """
    source.add_datastore_metadata(datastore=datastore)
    template = get_environment(docs_dir / "templates").get_template(
        f"{source.name}_child.rst.jinja"
    )
    data_source_dir = docs_dir / "data_sources"
    download_paths = [
        path.relative_to(data_source_dir)
        for path in (
            list((data_source_dir / source.name).glob("*.pdf"))
            + list((data_source_dir / source.name).glob("*.html"))
        )
        if path.is_file()
    ]
    # If PHMSA, also include .txt files in documentation
    if source.name == "phmsagas":
        download_paths += [
            path.relative_to(data_source_dir)
            for path in (list((data_source_dir / source.name).glob("*.txt")))
            if path.is_file()
        ]
    download_paths = sorted(download_paths)
    rendered = template.render(
        source=source,
        resource_groups={k: v for k, v in resource_groups.items() if v},
        download_paths=download_paths,
        ferc_accounts=load_compiled_metadata(source.name, "accounts"),
        ferc_schedules=load_compiled_metadata(source.name, "schedules"),
    )
    if output_path:
        Path(output_path).write_text(rendered)
    else:
        sys.stdout.write(rendered)


def data_sources_to_rst(
    docs_dir: Path = PUDL_DOCS_PATH, datastore: Datastore | None = None
) -> None:
    """Export data source metadata to RST for inclusion in the documentation."""
    logger.info("Exporting data source metadata to RST.")
    resources = all_resources()
    if datastore is None:
        datastore = Datastore(local_cache_path=PudlPaths().pudl_input)
    documented: set[str] = set()
    for name, output_path in zip(
        INCLUDED_SOURCES, data_source_page_paths(docs_dir), strict=True
    ):
        source = DataSource.from_id(name)
        groups = _source_resource_groups(name, resources)
        documented |= {res.name for group in groups.values() for res in group}
        data_source_to_rst(
            source,
            docs_dir=docs_dir,
            resource_groups=groups,
            output_path=str(output_path),
            datastore=datastore,
        )
    if undocumented := sorted({res.name for res in resources} - documented):
        raise ValueError(
            f"Tables not listed on any data source page: {undocumented}. Check their "
            "`sources` and the data sources in INCLUDED_SOURCES."
        )
