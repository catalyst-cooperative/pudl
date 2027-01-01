.. _data-dictionaries:

.. toctree::
   :maxdepth: 1
   :hidden:

   pudl_db

Other Data Dictionaries
=======================

Raw, Unprocessed Data
^^^^^^^^^^^^^^^^^^^^^
Certain raw datasets (e.g. FERC Form 1) require additional effort to process.
We load these raw sources into SQLite databases before feeding them into
the PUDL data pipeline. The dictionaries below provide key metadata on
these raw sources including table name, table
description, links to corresponding database tables,
raw file names, page numbers, and data reporting frequency.

.. toctree::
   :maxdepth: 1
   :titlesonly:

   ferc1_db

FERC Schedules and Accounts
^^^^^^^^^^^^^^^^^^^^^^^^^^^
Each FERC form is organized into schedules, and Forms 1, 2, 6 and 60 report against a
chart of accounts defined in 18 C.F.R. The pages below list every schedule and account
of each form, and the raw XBRL, DBF and PUDL tables that hold the data for each
schedule. They are generated from the compiled metadata described in
:ref:`access-ferc-metadata`.

.. toctree::
   :maxdepth: 1
   :titlesonly:

   ferc1_schedules_accounts
   ferc2_schedules_accounts
   ferc6_schedules_accounts
   ferc60_schedules_accounts
   ferc714_schedules_accounts

Code Descriptions
^^^^^^^^^^^^^^^^^
This section contains mappings of codes in the raw tables to their
corresponding labels and descriptions in the processed PUDL database tables.
For example, the code, NV, represents the full description "Never to exceed"
in the core_eia_codes_averaging_periods table.

.. toctree::
   :maxdepth: 1
   :titlesonly:

   codes_and_labels

Usage Warnings
^^^^^^^^^^^^^^

.. toctree::
   :maxdepth: 1
   :titlesonly:

   usage_warnings
