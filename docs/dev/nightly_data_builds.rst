.. _nightly-data-builds:

===============================================================================
Nightly Data Builds
===============================================================================

The complete ETL and tests are run each night on a Google Batch-managed VM
to ensure that any new changes merged into ``main`` are fully tested. These complete
builds also enable continuous deployment of PUDL's data outputs. If no changes have been
merged into ``main`` since the last time the builds ran, the builds are skipped.

The builds are kicked off by the ``build-pudl`` GitHub Action, which builds and
pushes a Docker image with PUDL installed to `Docker Hub <https://hub.docker.com/r/catalystcoop/pudl-etl>`__
and then launches a Google Batch job using that image. Inside the container,
``builds/pudl_batch.sh`` runs the ETL and tests and saves the raw build outputs to
``gs://builds.catalyst.coop`` -- a private bucket, not the public data distribution.
If the build succeeds, ``pudl_batch.sh`` triggers the separate ``deploy-pudl`` action,
which builds its own Docker image from the same commit and runs the ``pudl_deploy``
script (``src/pudl/scripts/pudl_deploy.py``) to actually publish the outputs. See
`Build Action`_ and `Deployment Action`_ below for details on each.

Breaking the Builds
-------------------
The nightly data builds based on the ``main`` branch are our comprehensive integration
tests. When they pass, we consider the results fit for public consumption.  The builds
are expected to pass. If they don't then someone needs to take responsibility for
getting them working again with some urgency.

Because of how long the full build and tests take, we don't typically run them
individually before merging every PR into ``main``. However, if you've added a new year
of data or made changes that are likely to affect the full ETL or data validations, it
is often worth running a full local build that resembles the nightly builds:

.. code-block:: console

   $ pixi run pudl-with-ferc-to-sqlite
   $ pixi run pytest-nightly

For local development, we recommend ``pixi run pudl-with-ferc-to-sqlite`` rather than
``pixi run pudl-with-ferc-to-sqlite-nightly``. The nightly ETL task uses the same asset
graph and datasets, but it is tuned for the higher-resource nightly build environment
and enables more verbose logging.

If your PR causes the build to fail, you are probably the best person to fix the
problem, since you already have context on all of the changes that went into it.

Having multiple PRs merged into ``main`` simultaneously when the builds are breaking
makes it ambiguous where the problem is coming from, makes debugging harder, and
diffuses responsibility for the breakage across several people, so it's important to fix
the breakage quickly. In some cases we may delay merging additional PRs into ``main``
if the builds are failing to avoid ambiguity and facilitate debugging.

Therefore, we've adopted the following etiquette regarding build breakage: On the
morning after you merge a PR into ``main``, you should check whether the nightly builds
succeeded by looking in the ``pudl-deployments`` Zulip stream (which all team members
should be subscribed to). If the builds failed, look at the logging output (which is
included as an attachment to the notification) and figure out what kind of failure
occurred:

  * If the failure is due to your changes, then you are responsible for fixing the
    problem and making a new PR to ``main`` that resolves it, and it should be a high
    priority. If you're stumped, ask for help!
  * If the failure is due to an infrastructural issue like the build server running out
    of memory and the build process getting killed, then you need to notify the member
    who is in charge of managing the builds (Currently :user:`zaneselvans`), and hand
    off responsibility for debugging and fixing the issue.
  * If the failure is the result of a transient problem outside of our control like a
    network connection failing, then wait until the next morning and repeat the above
    process. If the "transient" problem persists, bring it up with the person
    managing the builds.

Build Action
------------
The ``build-pudl`` GitHub action contains the main coordination logic for
the Nightly Data Builds. The action is triggered every night so any code changes are
tested nightly. During a nightly build, the action will automatically tag the current
commit on ``main`` with a tag that looks like ``nightly-YYYY-MM-DD``. If the action is
manually triggered, it will instead tag the build with a "branch" tag, that looks like
``branch-YYYY-MM-DD-HHMM-[GIT-HASH]-[BRANCH-BUILD-WAS-TRIGGERED-FROM]``. A push of a
stable release tag (``vYYYY.M.D``) also triggers ``build-pudl`` directly.

``build-pudl`` also determines the deployment environment for the build: nightly and
stable-tag-push builds deploy to ``production``, while manually dispatched branch
builds deploy to ``staging``. This is passed into the Batch container as the
``DEPLOYMENT_ENVIRONMENT`` environment variable.

``build-pudl`` also decides which cloud storage targets the build's outputs will be
published to. Nightly and stable builds always deploy to both GCS and S3. Manually
dispatched branch builds deploy to GCS by default and skip S3 to avoid egress
charges. The ``build-pudl`` workflow-dispatch form exposes ``deploy_to_gcs`` /
``deploy_to_s3`` checkboxes to override the default behaviors.

Upon a successful build (or if a successful build for the tagged commit already exists
-- see :doc:`run_a_release`), ``pudl_batch.sh`` uses the ``gh`` CLI to trigger the
``deploy-pudl`` action via ``workflow_dispatch``, passing the git tag, deployment
environment, and the two ``deploy_to_*`` flags as inputs. If neither storage target is
enabled there is nothing for ``deploy-pudl`` to do (since branch builds don't update git
branches, redeploy the data viewer, or trigger a Zenodo release), so ``pudl_batch.sh``
skips triggering it entirely. No deployment is the right choice when a build is run only
skips triggering it entirely. This gives us the option to trigger builds
**whose only job is to regenerate row counts,** and not have to eat
the cost of an unused deployment action.

The ``gcloud`` command in ``build-pudl`` requires certain Google Cloud
Platform (GCP) permissions to start and update the Google Batch VM. We use Workflow
Identity Federation to authenticate the GitHub Action with GCP in the GitHub Action
workflow.

Deployment Action
-----------------
The ``deploy-pudl`` action separates deployment from the build process. It's
``workflow_dispatch``-only: it never triggers on its own, it's always either
dispatched automatically by ``build-pudl``/``pudl_batch.sh`` after a successful build,
or dispatched manually (e.g. to redeploy an existing build, or to test deployment
changes on a branch -- see :doc:`run_a_release`).

The action takes a git tag, which should already have an associated successful build,
a ``deployment_environment`` (``staging`` or ``production``), and ``deploy_to_gcs`` /
``deploy_to_s3`` checkboxes (both default on when dispatched manually) that map to the
``pudl_deploy`` ``--deploy-gcs/--no-deploy-gcs`` and ``--deploy-s3/--no-deploy-s3``
options. It validates the tag format and, for nightly/stable tags (not branch tags),
confirms the tagged commit is actually an ancestor of ``main`` before proceeding -- this
stops a manually mistagged commit from being pushed to production via
``workflow_dispatch``, while still allowing a legitimate retry of an already-``main``
tag. It then runs ``pudl_deploy`` (``src/pudl/scripts/pudl_deploy.py``), which:

* Finds the outputs associated with the tag's build and uploads them to GCS and/or S3,
  clearing any stale objects at the destination first. Nightly and stable deploys
  upload to both; branch deploys upload to GCS only unless S3 was explicitly requested.
* Redeploys the PUDL Data Viewer ("Eel Hole") -- nightly deployments only.
* Updates the ``nightly``/``stable`` git branch and triggers a Zenodo release
  (unless it's a branch deployment).
* Sets a GCS temporary hold (deletion and overwrite protections) on the versioned
  release path -- stable, production deployments only.

Exactly which of these run, and which upload paths are used, is determined by a
single ``DeploymentPlan`` (see :class:`pudl.deploy.pudl.DeploymentPlan`).

A ``staging`` deployment uploads to a dedicated staging area that mirrors the
``production`` paths with a ``staging/`` prefix, and triggers a sandbox Zenodo release
instead of a production one. For example:

*Nightly production deployment paths:*
- s3://pudl.catalyst.coop/nightly
- s3://pudl.catalyst.coop/eel-hole

*Nightly staging deployment paths:*
- s3://pudl.catalyst.coop/staging/nightly
- s3://pudl.catalyst.coop/staging/eel-hole

Like the nightly build, each deployment saves a timestamped log to the build's
directory in ``gs://builds.catalyst.coop`` and sends a per-stage status notification
to the ``pudl-deployments`` Zulip stream.

Build and Release Identifiers
-----------------------------
Because the build and the deployment are separate actions, a build can't know what its
outputs will eventually be deployed as: the outputs of a nightly build or any other
commit in the history of ``main`` can later be deployed as a ``vYYYY.M.P`` release once
that commit is tagged. So the identifiers that describe the *build* are recorded when
the outputs are built, and the identifiers that describe the *release* are stamped onto
the outputs by ``pudl_deploy`` before they are uploaded (see
:mod:`pudl.deploy.release_identity`).

.. list-table::
   :header-rows: 1
   :widths: 18 30 52

   * - Identifier
     - Example
     - What it identifies
   * - Git commit SHA
     - ``8d43dadf5...`` (``git_sha``, ``pudl_git_sha``)
     - The exact code that ran. Immutable and unique. The same commit can be built
       several times, and be deployed under several tags.
   * - ``GIT_TAG``
     - ``nightly-2026-12-11``, ``branch-2026-12-11-1806-8d43dadf5-my-branch``,
       ``v2026.12.0`` (``pudl_git_tag``, ``git_tags``)
     - A human-readable name for a commit. In the *build* it is the tag the build was
       launched for. In the *deployment* it is the tag being deployed, which is
       what ``pudl_deploy`` stamps into the outputs. For a release it is also the Zenodo
       version and the name of the versioned bucket path.
   * - ``BUILD_ID``
     - ``nightly-2026-12-11-0100-8d43dadf5-main``
     - One particular run of the build, and the directory in ``gs://builds.catalyst.coop``
       holding its outputs. Distinct from the commit and tag, since a commit can be
       built more than once. (The ``deploy-pudl`` action sets its own, unrelated
       ``BUILD_ID`` for the deployment job. The distributed outputs record the build's
       ID in their marker file and in the ``build`` block of the datapackage.)
   * - ``BUILD_REF``
     - ``main``
     - The GitHub ref the workflow ran on. Mostly redundant with the end of
       ``BUILD_ID`` for PUDL builds, but it is the only record of the ref for FERC EQR
       builds.
   * - PUDL version
     - ``2026.12.0``, ``2026.12.1.dev3``
     - A human-readable label computed by hatch-vcs from the most recent ``v20*`` tag.
       Only meaningful for releases, where it is the tag without the ``v``. For
       other builds it is a commit count since the last release, which is not unique
       and can be undefined, so it is never used to identify a build. It appears in
       the datapackage ``version`` and in the docs URLs embedded in the datapackage.
   * - Datapackage ``id``
     - A UUID
     - One compilation of one datapackage descriptor. Changes every time the descriptor
       is rebuilt, even for the same commit.

Google Compute Engine
---------------------
We use ephemeral VMs created with `Google Batch <https://cloud.google.com/batch/docs>`__
to run the nightly builds. Once the build has finished -- successfully or not -- the VM
shuts itself down. Each workflow generates its Batch job configuration with the
``batch_config`` script (:mod:`pudl.scripts.batch_config`), which selects the VM
machine type and boot disk and tags the VM and its logs with the name of the pipeline
that launched it, so a shared `Cloud Monitoring dashboard
<https://console.cloud.google.com/monitoring/dashboards/builder/992bbe3f-17e6-49c4-a9e8-8f1925d4ec24>`__
can filter resource-usage metrics by pipeline. VM sizes are chosen to fit the memory-
and CPU-intensive steps of each pipeline and are tuned over time against that
dashboard. These VMs do not have swap space enabled, so if they run out of memory, the
build will immediately terminate.

The ``deploy-pudl-vm-service-account`` service account has permissions to:

1. Write logs to Cloud Logging.
2. Start and stop the VM so the container can shut the instance off when the ETL is
   complete, so Catalyst does not incur unnecessary charges.
3. Bill the ``catalyst-cooperative-pudl`` project for egress fees from accessing the
   ``zenodo-cache.catalyst.coop`` bucket. Note: The ``catalyst-cooperative-pudl`` won't
   be charged anything because the data stays within Google's network.
4. Write logs and build outputs to the ``gs://builds.catalyst.coop``,
   ``gs://pudl.catalyst.coop`` and ``s3://pudl.catalyst.coop`` buckets. Egress and
   storage costs for the S3 bucket are covered by `Amazon Web Services's Open Data
   Sponsorship Program <https://aws.amazon.com/opendata/open-data-sponsorship-program/>`__.

Build outputs and logs are saved to the ``gs://builds.catalyst.coop`` bucket so you can
access them later. Build logs and outputs are retained for 30 days and then deleted
automatically.

Docker
------
The Docker image the VMs pull installs the PUDL pixi environment. The VMs
are configured to run the ``builds/pudl_batch.sh`` script. This script:

1. Notifies the ``pudl-deployments`` Zulip stream that a build has started.
   Note: if the container is manually stopped, Zulip will not be notified.
2. Runs ``pixi run pudl-with-ferc-to-sqlite-nightly``.
3. Runs ``pixi run pytest-unit-nightly``, ``pixi run pytest-integration-nightly``,
   ``pixi run pytest-pipeline-nightly``, ``pixi run pytest-validate-nightly``, and
   ``pixi run pytest-validate-row-counts-nightly`` as separate stages. See
   :doc:`testing` for what each of these test tiers covers.
4. Copies the outputs and logs to a directory in the ``gs://builds.catalyst.coop``
   bucket, named ``<YYYY-MM-DD-HHMM>-<short git SHA>-<git ref>``, and writes a
   ``success`` marker file there if every stage passed.
5. Triggers the ``deploy-pudl`` action via ``gh workflow run`` (see `Deployment
   Action`_) -- ``pudl_batch.sh`` itself never writes to the public
   ``gs://pudl.catalyst.coop``/``s3://pudl.catalyst.coop`` distribution buckets.
6. Notifies the ``pudl-deployments`` Zulip stream with the final build status,
   including per-stage status and durations.

The ``pudl_batch.sh script`` is only intended to run on a Google Batch VM with
adequate permissions.

The nightly ETL task, nightly pytest tasks, and the nightly build script all share the
same ``DG_NIGHTLY_CONFIG`` environment variable, which points at
``src/pudl/package_data/settings/dg_nightly.yml`` relative to the repository root.
Using a repo-relative path avoids a second hard-coded config path for the container and
keeps the nightly build behavior centralized in pixi while still allowing local runs to
reuse the nightly pytest commands.

How to access the nightly build outputs from AWS
------------------------------------------------
You can download the outputs from a successful nightly build data directly from the
``s3://pudl.catalyst.coop`` bucket using the ``gcloud storage`` CLI, which can
access both GCS and S3 storage buckets.

.. code-block::

   gcloud storage ls s3://pudl.catalyst.coop

You should see a list of directories with version names:

.. code-block::

   s3://pudl.catalyst.coop/nightly/
   s3://pudl.catalyst.coop/stable/
   s3://pudl.catalyst.coop/v2025.10.0/
   s3://pudl.catalyst.coop/v2025.11.0/
   s3://pudl.catalyst.coop/v2025.12.1/
   s3://pudl.catalyst.coop/v2025.2.0/
   s3://pudl.catalyst.coop/v2025.5.0/
   s3://pudl.catalyst.coop/v2025.7.0/
   s3://pudl.catalyst.coop/v2025.8.0/
   s3://pudl.catalyst.coop/v2025.9.0/
   s3://pudl.catalyst.coop/v2025.9.1/
   ...

.. warning::

   If you download the files locally then you'll be responsible for updating them,
   making sure you have the right version, putting them in the right place on your
   computer, etc.

To copy these files directly to your computer you can use the ``gcloud storage cp``
command, which behaves very much like the Unix ``cp`` command:

.. code::

   gcloud storage cp s3://pudl.catalyst.coop/nightly/pudl.sqlite.zip ./

If you wanted to download all of the build outputs (more than 25GB!) you can use a
recursive copy:

.. code::

   gcloud storage cp --recursive s3://pudl.catalyst.coop/nightly/ ./

How to access the nightly build outputs and logs (for the Catalyst team only)
-----------------------------------------------------------------------------

Sometimes it is helpful to download the logs and data outputs of nightly builds when
debugging failures. To do this you'll need to set up the Google Cloud Software
Development Kit (SDK). It is installed as part of the PUDL pixi environment.

To authenticate with Google Cloud Platform (GCP) you'll need to run the following:

.. code::

  gcloud auth login

Initialize the ``gcloud`` command line interface and select the
``catalyst-cooperative-pudl`` project.

If it asks you whether you want to "re-initialize this configuration with new settings"
say yes.

.. code::

  gcloud init

Finally, use ``gcloud`` to establish application default credentials; this will allow
the project to be used for requester pays access through applications:

.. code::

  gcloud auth application-default login

.. tip::

   If you've done all this and you are still getting "ERROR: (gcloud.storage.hash)
   HTTPError 400: Bucket is a requester pays bucket but no user project provided."
   errors below, try:

   .. code::

      gcloud config set billing/quota_project catalyst-cooperative-pudl

To test whether your GCP account is set up correctly and authenticated you can run the
following command to list the contents of the cloud storage bucket containing the PUDL
data. This doesn't actually download any data, but will show you the versions
that are available:

.. code::

   gcloud storage ls --long --readable-sizes gs://builds.catalyst.coop

You should see a list of directories with build IDs that have a naming convention:
``<YYYY-MM-DD-HHMM>-<short git commit SHA>-<git branch>``.

To see what the outputs are for a given nightly build, you can use ``gcloud storage``
like this:

.. code::

    gcloud storage ls --long --readable-sizes gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main

      6.60MiB  2024-11-15T13:28:20Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/2024-11-15-0603-60f488239-main.log
     804.57MiB  2024-11-15T12:40:35Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/censusdp1tract.sqlite
     759.32MiB  2024-11-15T12:41:01Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc1_dbf.sqlite
       1.19GiB  2024-11-15T12:41:12Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc1_xbrl.sqlite
       2.16MiB  2024-11-15T12:39:23Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc1_xbrl_datapackage.json
       6.95MiB  2024-11-15T12:39:23Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc1_xbrl_taxonomy_metadata.json
     282.71MiB  2024-11-15T12:40:40Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc2_dbf.sqlite
     127.39MiB  2024-11-15T12:39:59Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc2_xbrl.sqlite
       2.46MiB  2024-11-15T12:40:54Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc2_xbrl_datapackage.json
       6.82MiB  2024-11-15T12:40:48Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc2_xbrl_taxonomy_metadata.json
       8.25MiB  2024-11-15T12:39:22Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc60_dbf.sqlite
      27.89MiB  2024-11-15T12:39:24Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc60_xbrl.sqlite
     942.19kiB  2024-11-15T12:39:22Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc60_xbrl_datapackage.json
       1.77MiB  2024-11-15T12:39:22Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc60_xbrl_taxonomy_metadata.json
     153.72MiB  2024-11-15T12:41:03Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc6_dbf.sqlite
      90.51MiB  2024-11-15T12:41:09Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc6_xbrl.sqlite
       1.32MiB  2024-11-15T12:40:47Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc6_xbrl_datapackage.json
       2.74MiB  2024-11-15T12:39:22Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc6_xbrl_taxonomy_metadata.json
       1.38GiB  2024-11-15T12:41:06Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc714_xbrl.sqlite
      83.39kiB  2024-11-15T12:40:46Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc714_xbrl_datapackage.json
     187.86kiB  2024-11-15T12:40:46Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/ferc714_xbrl_taxonomy_metadata.json
      15.06GiB  2024-11-15T12:42:17Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/pudl.sqlite
            0B  2024-11-15T12:39:22Z  gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/success
                                      gs://builds.catalyst.coop/2024-11-15-0603-60f488239-main/parquet/
   TOTAL: 23 objects, 21331056422 bytes (19.87GiB)

If you want to copy these files down directly to your computer, you can use
the ``gcloud storage cp`` command, which behaves very much like the Unix ``cp`` command:

.. code::

   gcloud storage cp gs://builds.catalyst.coop/<build ID>/pudl.sqlite ./

If you need to download all of the build outputs (~20GB!) you can do a recursive copy of
the whole directory hierarchy (note that this will incur egress charges):

.. code::

   gcloud storage cp --recursive gs://builds.catalyst.coop/<build ID>/ ./

For more background on ``gcloud storage`` see the
`quickstart guide <https://cloud.google.com/storage/docs/discover-object-storage-gcloud>`__
or check out the CLI documentation with:

.. code::

   gcloud storage --help
