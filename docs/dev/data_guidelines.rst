===============================================================================
Data and ETL Design Guidelines
===============================================================================

Here we list some technical norms and expectations that we strive to adhere to
and hope that contributors can also follow.

We're all learning as we go -- if you have suggestions for best practices we
might want to adopt, let us know!

-------------------------------------------------------------------------------
Input vs. Output Data
-------------------------------------------------------------------------------
It's important to differentiate between the original data we're attempting
to provide easy access to and analyses or data products that are derived from
that original data. The original data is meant to be archived and re-used as an
alternative to other users re-processing the raw data from various public
agencies. For the sake of reproducibility, it's important that we archive the
inputs alongside the outputs -- since the reporting agencies often go back and
update the data they have published without warning and without version
control.

-------------------------------------------------------------------------------
Minimize Data Alteration
-------------------------------------------------------------------------------
We are trying to provide a uniform, easy-to-use interface to existing public
data. We want to provide access to the original data, insofar as that is
possible, while still having it be uniform and easy-to-use. Some alteration is
unavoidable and other changes make the data much more usable, but these should
be made with care and documentation.

* **Make sure data is available at its full, original resolution.**
  Don't aggregate the data unnecessarily when it is brought into PUDL. However,
  creating tools to aggregate it in derived data products is very useful.

.. todo::

    Need fuller enumeration of data alteration / preservation principles.

Examples of Acceptable Changes
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* Converting all power plant capacities to MW, or all generation to MWh.
* Assigning uniform ``NA`` values.
* Standardizing :mod:`datetime` types.
* Re-naming columns to be the same across years and datasets.
* Assigning simple fuel type codes when the original data source uses free-form
  strings that are not programmatically usable.

Examples of Unacceptable Changes
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* Applying an inflation adjustment to a financial variable like fuel cost.
  There are a variety of possible inflation indices users might want to use,
  so that transformation should be applied in the output layer that sits on
  top of the original data.
* Aggregating data that has date/time information associated with it into a
  time series when the individual records do not pertain to unique timesteps.
  For example, the :doc:`EIA 923 <../data_sources/eia923>` Fuel Receipts and
  Costs table lists fuel deliveries by month, but each plant might receive
  several deliveries from the same supplier of the same fuel type in a month --
  the individual delivery information should be retained.
* Computing heat rates for generators in an original table that contains both
  fuel heat content and net electricity generation. The heat rate would
  be a derived value and not part of the original data.

.. _tidy-data:

-------------------------------------------------------------------------------
Make Tidy Data
-------------------------------------------------------------------------------
The best practices in data organization go by different names in data science,
statistics, and database design, but they all try to minimize data duplication
and ensure an easy to transform uniform structure that can be used for a wide
variety of purposes.

* Each column in a table represents a single, homogeneous variable.
* Each row in a table represents a single observation -- i.e. all of the
  variables reported in that row pertain to the same case/instance of
  something.
* Don't store the same value in more than one place -- each piece of data should
  have an authoritative source.
* Don't store derived values in the archived data sources.

Reading on Tidy Data
^^^^^^^^^^^^^^^^^^^^
* `Tidy Data <https://vita.had.co.nz/papers/tidy-data.pdf>`__
  A paper on the benefits of organizing data into single variable,
  homogeneously typed columns, and complete single observation records.
  Oriented toward the R programming language, but the ideas apply universally
  to organizing data. (Hadley Wickham, The Journal of Statistical Software,
  2014)
* `Good enough practices in scientific computing <https://doi.org/10.1371/journal.pcbi.1005510>`__
  A whitepaper from the organizers of
  `Software and Data Carpentry <https://carpentries.org/>`__
  on good habits to ensure your work is
  reproducible and reusable — both by yourself and others!
  (Greg Wilson et al., PLOS Computational Biology, 2017)
* `Best practices for scientific computing <https://doi.org/10.1371/journal.pbio.1001745>`__
  An earlier version of the above whitepaper aimed at a more technical,
  data-oriented set of scientific users.
  (Greg Wilson et al., PLOS Biology, 2014)
* `A Simple Guide to Five Normal Forms <http://www.bkent.net/Doc/simple5.htm>`__
  A classic 1983 rundown of database normalization. Concise, informal, and
  understandable, with a few good illustrative examples. Bonus points for the
  ASCII art.

-------------------------------------------------------------------------------
Use Consistent Units
-------------------------------------------------------------------------------
Different data sources often use different units to describe the same type of
quantities. Rather than force users to do endless conversions while using the
data, we try to convert similar quantities into the same units during ETL. For
example, we typically convert all electrical generation to MWh, plant
capacities to MW, and heat content to MMBtu (though, MMBtus are awful:
seriously M=1000 because Roman numerals? So MM is a million, despite the fact
that M/Mega is a million in SI. And a `BTU
<https://en.wikipedia.org/wiki/British_thermal_unit>`__ is... the amount of
energy required to raise the temperature of one an *avoirdupois pound* of water
by 1 degree *Fahrenheit*?! What century even is this?).

When adding or updating field metadata in :mod:`pudl.metadata.fields`, every numeric
field that measures a physical or financial quantity should carry a ``unit`` annotation.
Unit strings must follow `Pint expression syntax <https://pint.readthedocs.io/>`__. Do
**not** invent ad-hoc abbreviations; unit strings are published verbatim in
``datapackage.json`` and validated with an asset check. See :ref:`field_description` for
more details.

-------------------------------------------------------------------------------
Partition Big Data
-------------------------------------------------------------------------------
Our goal is for users to be able to run the ETL process on a decent laptop.  However,
some of the utility datasets are hundreds of gigabytes in size (e.g.
:doc:`/data_sources/epacems` or :doc:`FERC EQR </data_sources/ferceqr>`). Many users
will not need to use the entire dataset for the work they are doing. Partitioning the
data allows them to pull in only certain years, certain states, or other sensible
partitions of the data so that they don't run out of memory or disk space or have to
wait hours while data they don't need is being processed.

-------------------------------------------------------------------------------
Complete, Continuous Time Series
-------------------------------------------------------------------------------
Most of the data in PUDL are time series' ranging from hourly to annual in
resolution.

* **Label hourly intervals by their UTC start.** The row at 23:00 describes
  the hour up to, but excluding, 00:00 the following day. Preserve source
  labels in raw data. Convert hour endings to UTC and subtract one hour
  once, before joining or aggregating. Never shift data already labelled by
  the start. Use the source format to distinguish conventions at transitions,
  since a local reporting year can extend into the next UTC year.
* **Assume and provide contiguous time series.** Otherwise there are just too
  many possible combinations of cases to deal with. E.g. don't expect things to
  work if you pull in data from 2009-2010, and then also from 2016-2018, but
  not 2011-2015.
* **Assume and provide complete time series.** In data that is indexed by date
  or time, ensure that it is available as a complete time series even if some
  values are missing (and thus NA). Many time series analyses only work when
  all the timesteps are present.
