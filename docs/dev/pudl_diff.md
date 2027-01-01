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
command and the format of its JSON report.

-----------------------------------------------
PUDL Diff in the development process
-----------------------------------------------

To compare a single table of your local outputs in ``$PUDL_OUTPUT/parquet`` to the
latest nightly build, run:

.. code-block:: console

   $ pudl_diff out_eia__yearly_generators

To compare the entire database, we suggest running:

.. code-block:: console

   $ pudl_diff --download

For more, the behavior of the CLI and other functionality is documented in
the `pudl-diff documentation <https://docs.catalyst.coop/pudl-diff/>`__.

-----------------------------------------------
PUDL Diff in the build process
-----------------------------------------------

The ETL runs PUDL Diff as part of the nightly builds, comparing the current
branch against ``/nightly``. The outputs of the comparison are saved to the
internal GCS folder. The build script saves the summary report as a .txt file,
in addition to the structured JSON output, for ease of developer use. For now,
these outputs are not published to public GCS or S3 logs. When comparing
against earlier builds, neither differences nor errors fail the ETL
build; they are only recorded in the reports.
