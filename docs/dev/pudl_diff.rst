===============================================================================
PUDL Diff
===============================================================================

``pudl_diff`` compares two sets of PUDL Parquet outputs, table by table, and reports
on what changed: the schema, the row counts, and the rows themselves. We use it to
confirm that a change to the PUDL codebase, its dependencies, or its raw inputs did, or
didn't, change the data, and to see how nightly builds and stable releases differ.

It is developed in its own repository, at
`catalyst-cooperative/pudl-diff <https://github.com/catalyst-cooperative/pudl-diff>`__,
and published as the ``catalystcoop.pudl_diff`` package, which PUDL depends on. Its
`documentation <https://docs.catalyst.coop/pudl-diff/>`__ covers using the ``pudl_diff``
command and the format of its JSON report. This page covers how PUDL uses it.

Since PUDL is installed alongside it, ``pudl_diff`` uses PUDL's own definitions of the
nightly build's location, ``$PUDL_OUTPUT``, and the primary keys of PUDL's tables. By
default it compares the last nightly build against your local outputs in
``$PUDL_OUTPUT/parquet``:

.. code-block:: console

   $ pudl_diff out_eia__yearly_generators

-----------------------------------------------
PUDL Diff in the build process
-----------------------------------------------

The ETL runs PUDL Diff in the ``pudl_diff`` asset, which depends only on
``pudl_datapackage``. Its run config chooses between two modes:

* ``dg_fast.yml``, ``dg_full.yml``, and ``dg_pytest.yml`` set ``compare_to_self``,
  which compares the local outputs against themselves. This is a smoke test of PUDL
  Diff on the data just built, and downloads nothing. The asset fails unless every
  table is found to be identical. Its report is always in
  ``$PUDL_OUTPUT/pudl_diff/local-vs-local/``.
* ``dg_nightly.yml``, used by builds on Google Batch, compares against earlier builds.

Without any config, as when materializing assets from the Dagster UI, the asset
compares the outputs against themselves. To compare a local build against earlier
builds instead, launch it with a config that sets ``compare_to_self: false`` for
``pudl_diff``, and ``left_root`` too if you want to choose the baseline. Set
``run: false`` to turn the asset off.

FERC EQR tables are never compared.

A baseline in PUDL's public buckets is downloaded as its ``pudl_parquet.zip``
archive, rather than read in place, since comparing a large table reads much of it
more than once. If ``GCP_BILLING_PROJECT`` is set, as it is in builds and
deployments, the archive is downloaded from ``gs://pudl.catalyst.coop`` and that
project is billed for the requests. Otherwise it comes from S3, which needs no
credentials. Either way the report records the S3 path. This needs about 25 GB of
free space in the temporary directory (set by ``TMPDIR``) while each comparison
runs, and the copy is removed afterwards. Any other baseline, such as a local
directory given as ``left_root``, is read where it is. If the archive can't be
downloaded, that report is skipped, except in a stable release deployment, which
fails.

The baselines depend on the build's git tag:

* **Branch and nightly builds** compare against the last nightly build
  (``s3://pudl.catalyst.coop/nightly/``) and against the latest stable release.
* **Untagged builds**, such as local runs, compare against the last nightly build only.
* **Stable release builds** make no report in the ETL. Instead ``pudl_deploy``
  compares the prepared outputs against the previous stable release. This is a durable
  record of how the data changed from release to release, so if it can't be made, or
  any table can't be compared, the deployment fails. Differences don't fail it. Any
  reports carried in the build outputs, such as those of a nightly build being
  redeployed as a stable release, are replaced.

Stable releases are always read from, and recorded as, their versioned paths, e.g.
``s3://pudl.catalyst.coop/v2026.9.0/``, since the contents of
``s3://pudl.catalyst.coop/stable/`` change with every release. This includes a
``left_root`` that points at ``stable/``. The latest release is the highest version
in the bucket. Nightly builds have no permanent path.

Report names
------------

Each report is written to ``$PUDL_OUTPUT/pudl_diff/<left>-vs-<right>/``, replacing any
earlier report of the same name. The right side names the build being compared:

========================== =========================
Build                      Name
========================== =========================
Local run                  ``local``
Branch build               Its build ID
Nightly build              Its git tag
Stable release deployment  Its version
========================== =========================

The left side names the baseline. A stable release in PUDL's public buckets is named
for its version. Any other baseline is named for one of the git tags recorded in its
``datapackage.json``, preferring versioned release tags (``v20...``) to nightly build
tags (``nightly-...``), and those to branch build tags (``branch-...``). A baseline
with no tags is named ``datapackage-id-`` followed by the start of its datapackage ID.

For example, a nightly build might write ``nightly-2026-09-15-vs-nightly-2026-09-16``
and ``v2026.9.0-vs-nightly-2026-09-16``.

Since a build's outputs are saved to ``gs://builds.catalyst.coop/<build-id>/``, so are
its reports. Deployments then publish them with the rest of the outputs, in
``pudl_diff/`` and as a ``pudl_diff.zip`` archive (which is also uploaded to Zenodo
with stable releases).

PUDL Diff reports made in builds and deployments compare every table row by row,
however large, rather than skipping the row-level comparison of tables over the
command's default row limit.

When comparing against earlier builds, neither differences nor errors fail the ETL
build; they are only recorded in the reports.
