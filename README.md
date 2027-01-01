# The Public Utility Data Liberation Project (PUDL)

[![Project Status: Active](https://img.shields.io/badge/repo%20status-active-success)](https://www.repostatus.org/#active)
[![PyTest Status](https://img.shields.io/github/actions/workflow/status/catalyst-cooperative/pudl/pytest.yml?event=merge_group&label=pytest)](https://github.com/catalyst-cooperative/pudl/actions?query=workflow%3Apytest)
[![Codecov Test Coverage](https://img.shields.io/codecov/c/github/catalyst-cooperative/pudl?style=flat&logo=codecov)](https://codecov.io/gh/catalyst-cooperative/pudl)
[![pre-commit CI](https://results.pre-commit.ci/badge/github/catalyst-cooperative/pudl/main.svg)](https://results.pre-commit.ci/latest/github/catalyst-cooperative/pudl/main)
[![Docs Build Status](https://img.shields.io/github/actions/workflow/status/catalyst-cooperative/pudl/build-deploy-docs.yml?branch=main&event=push&label=docs)](https://docs.catalyst.coop/pudl/en/latest)
[![oc](https://img.shields.io/badge/Open%20Collective-donate-3385FF?logo=opencollective&logoColor=white)](https://opencollective.com/pudl)
[![Zenodo DOI PUDL Software](https://img.shields.io/badge/DOI-10.5281%2Fzenodo.3404014-1682D4?logo=zenodo&logoColor=white)](https://doi.org/10.5281/zenodo.3404014)
[![Zenodo DOI PUDL Data](https://img.shields.io/badge/DOI-10.5281%2Fzenodo.3653158-1682D4?logo=zenodo&logoColor=white)](https://doi.org/10.5281/zenodo.3653158)
[![Schedule a 1-on-1 chat with us about PUDL.](https://img.shields.io/badge/calend.ly-officehours-darkgreen)](https://calend.ly/catalyst-cooperative/pudl-office-hours)
[![Follow Catalyst Cooperative on Mastodon](https://img.shields.io/mastodon/follow/110855618428885893?domain=https%3A%2F%2Fmastodon.energy&style=social&color=%23000000&link=https%3A%2F%2Fmastodon.energy%2F%40catalystcoop)](https://mastodon.energy/@catalystcoop)
[![Follow Catalyst Cooperative on LinkedIn](https://img.shields.io/badge/LinkedIn-0077B5?style=flat&logo=linkedin&logoColor=white)](https://linkedin.com/company/catalyst-cooperative/)
[![Follow @catalyst.coop on BlueSky](https://img.shields.io/badge/Bluesky-0285FF?logo=bluesky&logoColor=fff&style=flat)](https://bsky.app/profile/catalyst.coop)
[![The PUDL Dataset on Kaggle](https://img.shields.io/badge/Kaggle-20BEFF?style=flat&logo=Kaggle&logoColor=white)](https://www.kaggle.com/datasets/catalystcooperative/pudl-project)
[![Catalyst Cooperative on YouTube](https://img.shields.io/badge/YouTube-%23FF0000.svg?logo=YouTube&logoColor=white)](https://youtube.com/@CatalystCooperative)
[![PUDL in the AWS Open Data Registry](https://img.shields.io/badge/Amazon_AWS-FF9900?style=flat&logo=amazonaws&logoColor=white)](https://registry.opendata.aws/catalyst-cooperative-pudl/)

## What is PUDL?

The [PUDL](https://catalyst.coop/pudl/) Project (pronounced puddle) is an open source
data processing pipeline that makes US energy data easier to access and use
programmatically.

Hundreds of gigabytes of valuable data are published by US government agencies, but it's
often difficult to work with. PUDL takes the original spreadsheets, CSV files, and
databases and turns them into a unified resource. This allows users to spend more time
on novel analysis and less time on data preparation.

The project is focused on serving researchers, activists, journalists, policy makers,
and small businesses that might not otherwise be able to afford access to this data from
commercial sources and who may not have the time or expertise to do all the data
processing themselves from scratch.

We want to make this data accessible and easy to work with for as wide an audience as
possible: anyone from a grassroots youth climate organizers working with Google sheets
to university researchers with access to scalable cloud computing resources and everyone
in between!

PUDL is comprised of three core components:

### Raw Data Archives

PUDL [archives](https://github.com/catalyst-cooperative/pudl-archiver) all our raw
inputs on [Zenodo](https://zenodo.org/communities/catalyst-cooperative/?page=1&size=20)
to ensure permanent, versioned access to the data. In the event that an agency changes
how it publishes data or deletes old files, the data processing pipeline will still have
access to the original inputs. Each of the data inputs may have several different
versions archived, and all are assigned a unique DOI (digital object identifier) and
made available through Zenodo's REST API. You can read more about the Raw Data Archives
in the [docs](https://docs.catalyst.coop/pudl/en/nightly/#raw-data-archives).

### Data Pipeline

The data pipeline (this repo) ingests raw data from the archives, cleans and integrates
it, and writes the resulting tables to [Apache Parquet](https://parquet.apache.org/)
files, with some accompanying metadata stored as JSON. The fully processed data is also
packaged into a single [DuckDB](https://duckdb.org) database and, for backwards
compatibility, a [SQLite](https://sqlite.org) database. Note that the `pudl.sqlite`
output is **deprecated** and will no longer be produced starting in 2027 — new work
should use the Parquet outputs or `pudl.duckdb`. Each release of the PUDL software
contains a set of DOIs indicating which versions of the raw inputs it processes. This
helps ensure that the outputs are replicable. You can read more about our ETL (extract,
transform, load) process in the [PUDL
documentation](https://docs.catalyst.coop/pudl/en/nightly/#the-etl-process).

### Data Warehouse

The Parquet, DuckDB, SQLite, and JSON outputs from the data pipeline, sometimes called
"PUDL outputs", are updated each night by an automated build process, and periodically
archived so that users can access the data without having to install and run our data
processing system. These outputs contain hundreds of tables and comprise a small
file-based data warehouse that can be used for a variety of energy system analyses.
Learn more about [how to access the PUDL
data](https://docs.catalyst.coop/pudl/en/nightly/data_access.html).

## What data is available?

PUDL currently integrates data from:

- **EIA Form 176** (work in progress):

    - [Source Docs](https://www.eia.gov/dnav/ng/TblDefs/NG_DataSources.html#s176)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/eia176.html)

- **EIA Form 191** (work in progress):

    - [Source Docs](https://www.eia.gov/naturalgas/ngqs/)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/eia191.html)

- **EIA Form 860**:

    - [Source Docs](https://www.eia.gov/electricity/data/eia860/)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/eia860.html)

- **EIA Form 860m**:

    - [Source Docs](https://www.eia.gov/electricity/data/eia860m/)

- **EIA Form 861**:

    - [Source Docs](https://www.eia.gov/electricity/data/eia861/)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/eia861.html)

- **EIA Form 923**:

    - [Source Docs](https://www.eia.gov/electricity/data/eia923/)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/eia923.html)

- **EIA Form 930**:

    - [Source Docs](https://www.eia.gov/electricity/gridmonitor/)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/eia930.html)

- **EIA Annual Energy Outlook (AEO)** (a few tables):

    - [Source Docs](https://www.eia.gov/outlooks/aeo/)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/eiaaeo.html)

- **EPA Continuous Emissions Monitoring System (CEMS)**:

    - [Source Docs](https://campd.epa.gov/)
    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/epacems.html)

- **FERC Form 1** (dozens of fully processed tables, plus raw data converted to
    SQLite):

    - [Source
        Docs](https://www.ferc.gov/industries-data/electric/general-information/electric-industry-forms/form-1-electric-utility-annual)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/ferc1.html)

- **FERC Form 714** (a few fully processed tables):

    - [Source
        Docs](https://www.ferc.gov/industries-data/electric/general-information/electric-industry-forms/form-no-714-annual-electric/data)
    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/ferc714.html)

- **FERC Electric Quarterly Reports (EQR)**:

    - [Source
        Docs](https://www.ferc.gov/industries-data/electric/power-sales-and-markets/electric-quarterly-reports-eqr)
    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/ferceqr.html)

- **FERC Form 2** (raw data converted to SQLite):

    - [Source
        Docs](https://www.ferc.gov/industries-data/natural-gas/industry-forms/form-2-2a-3-q-gas-historical-vfp-data)

- **FERC Form 6** (raw data converted to SQLite):

    - [Source
        Docs](https://www.ferc.gov/general-information-1/oil-industry-forms/form-6-6q-historical-vfp-data)

- **FERC Form 60** (raw data converted to SQLite):

    - [Source
        Docs](https://www.ferc.gov/form-60-annual-report-centralized-service-companies)

- **PHMSA Natural Gas Annual Reports**:

    - [Source
        Docs](https://www.phmsa.dot.gov/data-and-statistics/pipeline/gas-distribution-gas-gathering-gas-transmission-hazardous-liquids)
    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/phmsagas.html)

- **USDA Rural Utilities Service Form 7** (via FOIA requests):

    - [Source Docs](https://www.rd.usda.gov/resources/forms/rus-forms)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/rus7.html)

- **USDA Rural Utilities Service Form 12** (via FOIA requests):

    - [Source Docs](https://www.rd.usda.gov/resources/forms/rus-forms)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/rus12.html)

- **SEC Form 10-K** (Exhibit 21 Parent & Subsidiary Relationships)\*\*:

    - [Source
        Docs](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)
    - [PUDL Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/sec10k.html)

- **NREL Annual Technology Baseline (ATB) for Electricity**:

    - [Source Docs](https://atb.nlr.gov/electricity/2024/data)
    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/nrelatb.html)

- **GridPath Resource Adequacy Toolkit** (partial):

    - [Source Docs](https://gridlab.org/gridpathratoolkit/)
    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/gridpathratoolkit.html)

- **Vibrant Clean Energy Resource Adequacy Renewable Energy**:

    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/vcerare.html)

- **US Census Demographic Profile 1 Geodatabase**:

    - [Source
        Docs](https://www.census.gov/geographies/mapping-files/2010/geo/tiger-data.html)
    - [PUDL
        Docs](https://docs.catalyst.coop/pudl/en/nightly/data_sources/censusdp1tract.html)

## High Priority Target Datasets

If you're interested in any of these datasets, we'd love to integrate them into PUDL.
Get in touch!

- Additional fully processed FERC Form 1 tables, e.g. Transmission & Distribution
    assets
- Additional high value EIA AEO tables
- [EIA Thermoelectric Water Usage](https://www.eia.gov/electricity/data/water/)
- [FERC Form
    2](https://www.ferc.gov/industries-data/natural-gas/overview/general-information/natural-gas-industry-forms/form-22a-data)
    (Annual Report of Major Natural Gas Companies)
- [MHSA Mines](https://arlweb.msha.gov/OpenGovernmentData/OGIMSHA.asp)

## How do I access the data?

For details on how to access PUDL data, see the [data access
documentation](https://docs.catalyst.coop/pudl/en/nightly/data_access.html). A quick
summary:

- [PUDL Data Viewer](https://data.catalyst.coop) provides search, live preview, and
    CSV export for our processed data. Currently it doesn't provide access to the *raw*
    FERC data, but we are working on adding the FERC databases ASAP.
- [Kaggle](https://docs.catalyst.coop/pudl/en/nightly/data_access.html#access-kaggle)
    provides easy Jupyter notebook access to the PUDL data, updated weekly:
    <https://www.kaggle.com/datasets/catalystcooperative/pudl-project>
- [Cloud
    storage](https://docs.catalyst.coop/pudl/en/nightly/data_access.html#access-cloud)
    is populated by our nightly data builds, and is free to access thanks to the [AWS
    Open Data Registry](https://registry.opendata.aws/catalyst-cooperative-pudl/).
- [Zenodo](https://docs.catalyst.coop/pudl/en/nightly/data_access.html#access-zenodo)
    provides stable long-term access to our versioned data releases with a citeable DOI:
    <https://doi.org/10.5281/zenodo.3653158>. See [How to Cite
    PUDL](https://docs.catalyst.coop/pudl/en/nightly/citations_media/how_to_cite_pudl.html).
- [The PUDL Development
    Environment](https://docs.catalyst.coop/pudl/en/nightly/dev/dev_setup.html) lets you
    run the PUDL data processing pipeline locally.

## Organizations using PUDL

<!-- --8<-- [start:orgs] -->

This is a partial list of organizations that have used PUDL in their work. If your
organization uses PUDL we'd love to list you here! Please open a pull request or email
us at [hello@catalyst.coop](mailto:hello@catalyst.coop)!

- [RMI](https://rmi.org) via both their [Utility Transition
    Hub](https://utilitytransitionhub.rmi.org/) and [Optimus financial modeling
    tool](https://utilitytransitionhub.rmi.org/optimus/)
- [The ZERO Lab at Princeton University](https://zero.lab.princeton.edu)
- [PyPSA-USA](https://github.com/PyPSA/pypsa-usa) an open source power systems model.
- [Energy Innovation](https://energyinnovation.org)
- [The PowerGenome Project](https://github.com/PowerGenome/PowerGenome)
- [Singularity Energy](https://singularity.energy)
- [The Open Grid Emissions Initiative](https://singularity.energy/open-grid-emissions)
- [SwitchBox](https://switch.box)
- [Vote Solar](https://votesolar.org)
- [The Deployment Gap Model Education Fund](https://www.deploymentgap.fund/)

<!-- --8<-- [end:orgs] -->

## Contributing to PUDL

Find PUDL useful? Want to help make it better? There are lots of ways to help!

- Check out our [contribution
    guide](https://docs.catalyst.coop/pudl/en/nightly/CONTRIBUTING.html) including our
    [Code of Conduct](https://docs.catalyst.coop/pudl/en/nightly/code_of_conduct.html).
- You can file a bug report, make a feature request, or ask questions in the [Github
    issue tracker](https://github.com/catalyst-cooperative/pudl/issues).
- Feel free to fork the project and make a pull request with new code, better
    documentation, or example notebooks.
- [Hire us to do some custom analysis](https://catalyst.coop/hire-catalyst/) and allow
    us to integrate the resulting code into PUDL.

## PUDL Sustainers

<!-- --8<-- [start:sustainers] -->

The PUDL Sustainers provide ongoing financial support to ensure the open data keeps
flowing, and the project is sustainable long term. They're also involved in our
quarterly planning process. To learn more see [the PUDL Project page on Open
Collective](https://opencollective.com/pudl).

### Gigawatt Tier (≥$25,000/year) ⚡⚡⚡

#### [RMI](https://rmi.org)

<a href="https://rmi.org"><img src="https://raw.githubusercontent.com/catalyst-cooperative/pudl/main/docs/images/logos/RMI.png" alt="RMI" width="500"></a>

#### [GridLab](https://gridlab.org)

<a href="https://gridlab.org"><img src="https://raw.githubusercontent.com/catalyst-cooperative/pudl/main/docs/images/logos/GridLab.png" alt="GridLab" width="500"></a>

### Megawatt Tier (≥$5,000/year) ⚡⚡

Become our first [Megawatt tier sustainer](https://opencollective.com/pudl)!

### Kilowatt Tier (≥$1,000/year) ⚡

#### [Singularity Energy](https://singularity.energy)

<a href="https://singularity.energy"><img src="https://raw.githubusercontent.com/catalyst-cooperative/pudl/main/docs/images/logos/Singularity.png" alt="Singularity Energy" width="300"></a>

<!-- --8<-- [end:sustainers] -->

## Major Grant Funders

<!-- --8<-- [start:grants] -->

### [The Alfred P. Sloan Foundation](https://sloan.org/programs/research/energy-and-environment/)

<a href="https://sloan.org/programs/research/energy-and-environment/"><img src="https://raw.githubusercontent.com/catalyst-cooperative/pudl/main/docs/images/logos/Sloan.png" alt="Alfred P. Sloan Foundation Energy and Environment Program" height="150"></a>

The PUDL Project has been supported by four grants from the [Alfred P. Sloan
Foundation's Energy and Environment
Program](https://sloan.org/programs/research/energy-and-environment), in 2019, 2021,
2024, and 2026.

### [The National Science Foundation](https://new.nsf.gov/funding/opportunities/pathways-enable-open-source-ecosystems-pose)

<a href="https://new.nsf.gov/funding/opportunities/pathways-enable-open-source-ecosystems-pose"><img src="https://raw.githubusercontent.com/catalyst-cooperative/pudl/main/docs/images/logos/NSF.png" alt="National Science Foundation Pathways to Enable Open Source Ecosystems (POSE)" height="150"></a>

The PUDL Project was awarded a grant from the National Science Foundation's [Pathways to
Enable Open Source Ecosystems (POSE)
program](https://new.nsf.gov/funding/opportunities/pathways-enable-open-source-ecosystems-pose)
([award 2346139](https://www.nsf.gov/awardsearch/showAward?AWD_ID=2346139)) in 2024.

<!-- --8<-- [end:grants] -->

## Licensing

In general, our code, data, and other work are permissively licensed for use by anybody,
for any purpose, so long as you give us credit for the work we've done.

- The PUDL software is released under [the MIT
    License](https://opensource.org/licenses/MIT).
- The PUDL data and documentation are published under the [Creative Commons
    Attribution License v4.0](https://creativecommons.org/licenses/by/4.0/) (CC-BY-4.0).
    See [How to Cite
    PUDL](https://docs.catalyst.coop/pudl/en/nightly/citations_media/how_to_cite_pudl.html)
    for how to give us credit.

## Contact Us

- For bug reports, feature requests, and other software or data issues please make a
    [GitHub Issue](https://github.com/catalyst-cooperative/pudl/issues).
- For more general support, questions, or other conversations around the project that
    might be of interest to others, check out the [GitHub
    Discussions](https://github.com/catalyst-cooperative/pudl/discussions)
- If you'd like to get occasional updates about the project [sign up for our email
    list](https://catalyst.coop/updates/).
- Want to schedule a time to chat with us one-on-one about your PUDL use case, ideas
    for improvement, or get some personalized support? Join us for [Office
    Hours](https://calend.ly/catalyst-cooperative/pudl-office-hours)
- [Follow us here on GitHub](https://github.com/catalyst-cooperative/)
- Follow us on Mastodon:
    [@CatalystCoop@mastodon.energy](https://mastodon.energy/@CatalystCoop)
- Follow us on BlueSky: [@catalyst.coop](https://bsky.app/profile/catalyst.coop)
- [Follow us on LinkedIn](https://www.linkedin.com/company/catalyst-cooperative/)
- [Follow us on HuggingFace](https://huggingface.co/catalyst-cooperative)
- [Follow us on Kaggle](https://www.kaggle.com/catalystcooperative/)
- [Follow us on YouTube](https://youtube.com/@CatalystCooperative)
- [Join our
    Slack](https://join.slack.com/t/catalystcooperative/shared_invite/zt-2yg1v2sb7-GsoGlA9Ojc_LCJ00vPWKbQ)
- More info on our website: <https://catalyst.coop>
- Email us if you'd like to hire us to provide customized data extraction and
    analysis: [hello@catalyst.coop](mailto:hello@catalyst.coop)

## About Catalyst Cooperative

[Catalyst Cooperative](https://catalyst.coop) is a small group of data wranglers and
policy wonks organized as a worker-owned cooperative consultancy. Our goal is a more
just, livable, and sustainable world. We integrate public data and perform custom
analyses to inform public policy ([Hire us!](https://catalyst.coop/hire-catalyst)). Our
focus is primarily on mitigating climate change and improving electric utility
regulation in the United States.
