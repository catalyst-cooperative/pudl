#!/usr/bin/bash
# This script runs the entire PUDL ETL and validation tests in a docker container.
# We manage the deployment of the container using a GHA launched Google Batch VM.
# This script won't work locally because it needs adequate GCP permissions.
# It assumes that the PUDL pixi environment is activated.

# Assert that PUDL_ROOT_PATH is set by the container and points to a valid directory.
cd "${PUDL_ROOT_PATH:?PUDL_ROOT_PATH must be set by the build container}" || exit 1

# Fail immediately, rather than hours later when we finally try to trigger the
# deployment, if this envvar was never wired through to the container.
: "${DEPLOYMENT_ENVIRONMENT:?DEPLOYMENT_ENVIRONMENT must be set by the build container}"

# Select the PUDL-specific dagster configuration from the repo copy.
cp "${PUDL_ROOT_PATH}/builds/dagster-pudl.yaml" "${DAGSTER_HOME}/dagster.yaml"

function send_zulip_msg() {
    local message="$1"
    if [[ -z "${ZULIP_API_KEY:-}" ]]; then
        echo "Skipping Zulip notification: ZULIP_API_KEY is unset." >&2
        return 0
    fi

    set +x
    curl --silent --show-error \
        -X POST "https://catalyst-cooperative.zulipchat.com/api/v1/messages" \
        -u "build-status-bot@catalyst-cooperative.zulipchat.com:${ZULIP_API_KEY}" \
        -d "type=stream" \
        -d "to=pudl-deployments" \
        -d "topic=build-deploy-pudl" \
        --data-urlencode "content=${message}" ||
        echo "Warning: Zulip notification failed." >&2
    set -x
}

function authenticate_gcp() {
    # Set the default gcloud project id so the gcloud storage operations know what project to bill
    echo "Authenticating to GCP"
    gcloud config set project "$GCP_BILLING_PROJECT"
}

function run_dagster() {
    # shellcheck disable=SC2153
    local build_id="${BUILD_ID}"
    echo "Launching Dagster and running the PUDL job"
    send_zulip_msg ":rocket: Launching Dagster and running the PUDL job for ${build_id}"
    pixi run pudl-with-ferc-to-sqlite-nightly
}

function upload_logfile_snapshot() {
    # The logfile is still being appended to by the `tee` in `exec` below --
    # including by the output of the gcloud commands doing the uploading -- so
    # uploading it directly makes gcloud fail with "Source file size changed
    # post-initiation" whenever a write lands between gcloud stat-ing the file
    # and finishing its upload. Upload a static copy instead.
    local snapshot
    local status
    snapshot="$(mktemp)"
    cp "$LOGFILE" "$snapshot" &&
        gcloud storage --quiet cp "$snapshot" "${PUDL_GCS_OUTPUT}/${BUILD_ID}.log"
    status=$?
    rm -f "$snapshot"
    return "$status"
}

function save_outputs_to_gcs() {
    echo "Copying outputs to GCP bucket $PUDL_GCS_OUTPUT" &&
        gcloud storage --quiet cp -r "$PUDL_OUTPUT" "$PUDL_GCS_OUTPUT" &&
        gcloud storage --quiet cp -r "dbt/seeds/etl_full_row_counts.csv" "$PUDL_GCS_OUTPUT" &&
        upload_logfile_snapshot &&
        rm -f "$PUDL_OUTPUT/success"
}

function run_pudl_diff() {
    local output_path="${PUDL_ROOT_PATH}/pudl-diff"
    local report_path="${output_path}/pudl_diff_report.json"
    local summary_path="${output_path}/pudl_diff_summary.txt"
    local gcs_path="${PUDL_GCS_OUTPUT}/pudl-diff"
    local diff_status=0

    echo "Comparing this build with the latest successful nightly build"
    pixi run pudl_diff \
        --right "$PUDL_OUTPUT/parquet" \
        --output-path "$output_path" \
        --download \
        --max-compare-rows 0 || # Compare all rows
        diff_status=$?

    if [[ ! -f "$report_path" ]]; then
        echo "pudl_diff did not produce its expected report at $output_path" >&2
        return 2
    fi

    # We upload the outputs of the diff before we generate the report,
    # as we need to specify the content-type of the report on upload.
    echo "Uploading pudl_diff report and table-level comparisons to ${PUDL_GCS_OUTPUT}/pudl-diff"
    gcloud storage --quiet cp "$output_path/"* "$gcs_path/" || return $?

    # Re-create the diff from the report and pipe it to a summary txt file.
    pixi run pudl_diff --from-report "$report_path" >"$summary_path" 2>&1

    # Upload the processed report as a textfile
    # specifying charset in order to render emojis as expected
    gcloud storage --quiet cp \
        --content-type='text/plain; charset=utf-8' \
        "$summary_path" "$gcs_path/"

    # Force diff summary to Unicode so browser doesn't assume it's ASCII
    gcloud storage objects update \
      "${PUDL_GCS_OUTPUT}/pudl-diff/pudl_diff_summary.txt" \
      --content-type="text/plain; charset=utf-8" || return $?

    if [[ "$diff_status" == 1 ]]; then
        echo "PUDL outputs differ from the latest successful nightly build"
        return 0
    elif [[ "$diff_status" != 0 ]]; then
        echo "pudl_diff failed with exit code $diff_status" >&2
        return "$diff_status"
    fi

    return 0
}


function trigger_deployment() {
    set +x &&
        echo "Triggering the PUDL deployment workflow using the GitHub CLI" &&
        GH_TOKEN="${PUDL_BOT_PAT}" gh workflow run deploy-pudl.yml \
            --repo catalyst-cooperative/pudl \
            --ref "${BUILD_REF}" \
            -f "git_tag=${GIT_TAG}" \
            -f "deployment_environment=${DEPLOYMENT_ENVIRONMENT}" \
            -f "deploy_to_gcs=${DEPLOY_TO_GCS}" \
            -f "deploy_to_s3=${DEPLOY_TO_S3}" &&
        set -x
}

function any_deployment_target_enabled() {
    # If neither cloud storage target is enabled there's nothing for deploy-pudl
    # to do (branch builds don't update git branches, redeploy the viewer, or
    # trigger Zenodo), so we skip triggering it entirely.
    [[ "${DEPLOY_TO_GCS}" == "true" || "${DEPLOY_TO_S3}" == "true" ]]
}

function stage_emoji() {
    local stage_status=$1
    if [[ $stage_status == "$STAGE_SKIPPED" ]]; then
        printf ':ghost:'
    elif [[ $stage_status == 0 ]]; then
        printf ':check:'
    else
        printf ':x:'
    fi
}

function pudl_logfile_links() {
    local build_id="${BUILD_ID}"
    local download_url="https://storage.cloud.google.com/builds.catalyst.coop/${build_id}/${build_id}.log"
    local diff_summary_url="https://storage.cloud.google.com/builds.catalyst.coop/${build_id}/pudl-diff/pudl_diff_summary.txt"
    # we need to trim off the last dash-delimited section off the build ID to get a valid log link
    local console_url="https://console.cloud.google.com/batch/jobsDetail/regions/us-west1/jobs/run-etl-${build_id%-*}/logs?project=catalyst-cooperative-pudl"
    local browser_url="https://console.cloud.google.com/storage/browser/builds.catalyst.coop/${build_id}"
    printf '## Review PUDL Build Logs\n\n'
    # shellcheck disable=SC2016
    printf '* GCS URL: `gs://builds.catalyst.coop/%s/%s.log`\n' "${build_id}" "${build_id}"
    printf '* [Download PUDL build logs to review locally](%s)\n' "${download_url}"
    printf '* [EXPERIMENTAL: View the PUDL diff summary](%s)\n' "${diff_summary_url}"
    printf '* [Review PUDL build logs in the Google Cloud Console](%s)\n' "${console_url}"
    printf '* [Browse full build outputs in the Google Cloud Console](%s)\n' "${browser_url}"
}

function format_stage_duration() {
    local elapsed_seconds=$1
    local elapsed_hours=$((elapsed_seconds / 3600))
    local elapsed_minutes=$(((elapsed_seconds % 3600) / 60))
    local remaining_seconds=$((elapsed_seconds % 60))

    # Always include hours to avoid ambiguity when scanning stage timings.
    printf '%02d:%02d:%02d' "$elapsed_hours" "$elapsed_minutes" "$remaining_seconds"
}

function set_stage_duration() {
    local duration_var=$1
    local elapsed_seconds=$2

    # Store the formatted duration in the caller-supplied shell variable name.
    printf -v "$duration_var" '%s' "$(format_stage_duration "$elapsed_seconds")"
}

function get_total_build_duration() {
    local now_epoch_seconds

    now_epoch_seconds=$(date +%s)
    format_stage_duration "$((now_epoch_seconds - BUILD_START_EPOCH_SECONDS))"
}

function run_stage() {
    local status_var=$1
    local duration_var=$2
    shift 2

    # Most stages follow the same pattern: run, capture the command status, and
    # record how long the stage took.
    # SECONDS automatically increments each second the script is running, so if
    # we set it to 0, we get a stopwatch.
    SECONDS=0
    "$@"
    printf -v "$status_var" '%s' "$?"
    set_stage_duration "$duration_var" "$SECONDS"
}

function stage_failed() {
    local stage_status=$1

    [[ "$stage_status" != "$STAGE_SKIPPED" && "$stage_status" != 0 ]]
}

function exit_on_stage_failure() {
    local stage_status=$1

    # Required stages fail fast instead of letting later steps continue in a
    # half-broken build environment.
    if stage_failed "$stage_status"; then
        exit 1
    fi
}

function require_stage_success() {
    local stage_status=$1

    # Deployment requires every preceding stage to have actually run and
    # succeeded. A skipped stage (status == STAGE_SKIPPED) means the step was
    # never attempted, which is just as unsafe to deploy from as a failure.
    if [[ "$stage_status" != 0 ]]; then
        exit 1
    fi
}

function any_stage_failed() {
    local stage_status

    for stage_status in "$@"; do
        if stage_failed "$stage_status"; then
            return 0
        fi
    done

    return 1
}

function notify_zulip() {
    # Notify pudl-deployments Zulip stream of deployment status
    local total_build_duration
    local nl=$'\n'

    echo "Notifying Zulip about deployment status"
    total_build_duration=$(get_total_build_duration)

    if [[ "$1" == "success" ]]; then
        message="${nl}# :check: PUDL Data Build Succeeded!! :partygritty: :database_parrot: :blob-dance:${nl}${nl}"
    elif [[ "$1" == "failure" ]]; then
        message="${nl}# :x: PUDL Data Build Failed :fiiiiine: :sob: :cry_spin:${nl}${nl}"
    else
        echo "Invalid deployment status"
        exit 1
    fi

    message+="- Build ID: \`${BUILD_ID}\`${nl}"
    message+="## :time: Total Build Duration: \`[${total_build_duration}]\`${nl}${nl}"
    message+="## Build Stage Status${nl}${nl}"
    message+=":check: = SUCCESS; :x: = FAILURE; :ghost: = SKIPPED${nl}${nl}"
    message+="| Stage | Status | Duration |${nl}"
    message+="|:---|:---:|:---:|${nl}"
    message+="| Run PUDL Dagster Job | $(stage_emoji "$DAGSTER_STATUS") | \`[${DAGSTER_DURATION:---:--:--}]\` |${nl}"
    message+="| Unit Tests | $(stage_emoji "$UNIT_TEST_STATUS") | \`[${UNIT_TEST_DURATION:---:--:--}]\` |${nl}"
    message+="| Integration Tests | $(stage_emoji "$INTEGRATION_TEST_STATUS") | \`[${INTEGRATION_TEST_DURATION:---:--:--}]\` |${nl}"
    message+="| Pipeline Tests | $(stage_emoji "$PIPELINE_TEST_STATUS") | \`[${PIPELINE_TEST_DURATION:---:--:--}]\` |${nl}"
    message+="| Data Validations (FKs/dbt) | $(stage_emoji "$DATA_VALIDATION_STATUS") | \`[${DATA_VALIDATION_DURATION:---:--:--}]\` |${nl}"
    message+="| Row Count Checks (dbt) | $(stage_emoji "$ROW_COUNT_VALIDATION_STATUS") | \`[${ROW_COUNT_VALIDATION_DURATION:---:--:--}]\` |${nl}"
    message+="| Save Build Outputs | $(stage_emoji "$SAVE_OUTPUTS_STATUS") | \`[${SAVE_OUTPUTS_DURATION:---:--:--}]\` |${nl}"
    message+="| EXPERIMENTAL: Compare Outputs with Nightly | $(stage_emoji "$PUDL_DIFF_STATUS") | \`[${PUDL_DIFF_DURATION:---:--:--}]\` |${nl}"
    message+="| Trigger Deployment | $(stage_emoji "$TRIGGER_DEPLOYMENT_STATUS") | \`[${TRIGGER_DEPLOYMENT_DURATION:---:--:--}]\` |${nl}${nl}"
    message+="$(pudl_logfile_links)"

    send_zulip_msg "$message"
}

function cleanup_on_exit() {
    local exit_code=$?

    # Skipped builds must not write anything to PUDL_GCS_OUTPUT: doing so creates
    # a near-empty object path for this build_id that deploy-pudl can mistake for
    # the actual (older) successful build's outputs, breaking deployment. See #5579.
    if [[ "${BUILD_SKIPPED:-false}" != "true" && -n "${LOGFILE:-}" && -f "$LOGFILE" && -n "${PUDL_GCS_OUTPUT:-}" ]]; then
        upload_logfile_snapshot || true
    fi

    rm -f ~/.aws/credentials

    if [[ $exit_code -eq 0 ]] && ! any_stage_failed \
        "$DAGSTER_STATUS" \
        "$UNIT_TEST_STATUS" \
        "$INTEGRATION_TEST_STATUS" \
        "$PIPELINE_TEST_STATUS" \
        "$DATA_VALIDATION_STATUS" \
        "$ROW_COUNT_VALIDATION_STATUS" \
        "$SAVE_OUTPUTS_STATUS" \
        "$PUDL_DIFF_STATUS"; then
        notify_zulip "success" || true
    else
        notify_zulip "failure" || true
    fi

    return "$exit_code"
}

########################################################################################
# MAIN SCRIPT
########################################################################################
# Keep the logfile *outside* of PUDL_OUTPUT: save_outputs_to_gcs recursively
# copies that whole directory, and a file still being written to during the copy
# makes gcloud abort the transfer. It's uploaded separately, as a static
# snapshot, by upload_logfile_snapshot.
LOGFILE="${PUDL_ROOT_PATH}/${BUILD_ID}.log"
STAGE_SKIPPED="skipped"
BUILD_START_EPOCH_SECONDS=$(date +%s)

# Initialize our stage-status variables so they all definitely have a value to check
DAGSTER_STATUS="$STAGE_SKIPPED"
UNIT_TEST_STATUS="$STAGE_SKIPPED"
INTEGRATION_TEST_STATUS="$STAGE_SKIPPED"
PIPELINE_TEST_STATUS="$STAGE_SKIPPED"
DATA_VALIDATION_STATUS="$STAGE_SKIPPED"
ROW_COUNT_VALIDATION_STATUS="$STAGE_SKIPPED"
SAVE_OUTPUTS_STATUS="$STAGE_SKIPPED"
PUDL_DIFF_STATUS="$STAGE_SKIPPED"
TRIGGER_DEPLOYMENT_STATUS="$STAGE_SKIPPED"

# Set to true when we find an existing successful build for this commit and skip the ETL.
BUILD_SKIPPED=false

DAGSTER_DURATION=""
UNIT_TEST_DURATION=""
INTEGRATION_TEST_DURATION=""
PIPELINE_TEST_DURATION=""
DATA_VALIDATION_DURATION=""
ROW_COUNT_VALIDATION_DURATION=""
SAVE_OUTPUTS_DURATION=""
PUDL_DIFF_DURATION=""
TRIGGER_DEPLOYMENT_DURATION=""

# Set these variables *only* if they are not already set by the container or workflow:
: "${PUDL_GCS_OUTPUT:=gs://builds.catalyst.coop/$BUILD_ID}"
# Nightly/stable builds deploy to both cloud storage targets; branch builds set
# these explicitly via the build-pudl workflow inputs.
: "${DEPLOY_TO_GCS:=true}"
: "${DEPLOY_TO_S3:=true}"
# Keep the nightly Dagster config path repo-relative so the same pixi task commands
# work both locally and inside the nightly build container.
: "${DG_NIGHTLY_CONFIG:=src/pudl/package_data/settings/dg_nightly.yml}"
export DG_NIGHTLY_CONFIG

touch "$LOGFILE"
exec > >(tee -a "$LOGFILE") 2>&1
trap cleanup_on_exit EXIT

# Check if there are any existing builds associated with the current commit
if pixi run pudl_check_for_build "$GIT_TAG"; then
    BUILD_SKIPPED=true
    if any_deployment_target_enabled; then
        run_stage TRIGGER_DEPLOYMENT_STATUS TRIGGER_DEPLOYMENT_DURATION trigger_deployment
        if any_stage_failed "$TRIGGER_DEPLOYMENT_STATUS"; then
            echo "Found successful build, but failed to trigger deployment"
            exit 1
        fi
        echo "Found a successful build and triggered a deployment"
    else
        echo "Found a successful build; skipping deployment (no GCS or S3 target enabled)"
    fi
    exit 0
fi

if ! {
    authenticate_gcp &&
        python -c "from dagster import DagsterInstance; DagsterInstance.get()"
}; then
    exit 1
fi

run_stage DAGSTER_STATUS DAGSTER_DURATION run_dagster
run_stage UNIT_TEST_STATUS UNIT_TEST_DURATION pixi run pytest-unit-nightly
run_stage INTEGRATION_TEST_STATUS INTEGRATION_TEST_DURATION pixi run pytest-integration-nightly
run_stage PIPELINE_TEST_STATUS PIPELINE_TEST_DURATION pixi run pytest-pipeline-nightly
run_stage DATA_VALIDATION_STATUS DATA_VALIDATION_DURATION pixi run pytest-validate-nightly
run_stage ROW_COUNT_VALIDATION_STATUS ROW_COUNT_VALIDATION_DURATION pixi run pytest-validate-row-counts-nightly

if ! any_stage_failed \
    "$DAGSTER_STATUS" \
    "$UNIT_TEST_STATUS" \
    "$INTEGRATION_TEST_STATUS" \
    "$PIPELINE_TEST_STATUS" \
    "$DATA_VALIDATION_STATUS" \
    "$ROW_COUNT_VALIDATION_STATUS"; then
    touch "$PUDL_OUTPUT/success"
fi

# Generate new row counts for all tables in the PUDL database
dbt_helper update-tables --clobber --row-counts all

run_stage SAVE_OUTPUTS_STATUS SAVE_OUTPUTS_DURATION save_outputs_to_gcs

require_stage_success "$DAGSTER_STATUS"
require_stage_success "$UNIT_TEST_STATUS"
require_stage_success "$INTEGRATION_TEST_STATUS"
require_stage_success "$PIPELINE_TEST_STATUS"
require_stage_success "$DATA_VALIDATION_STATUS"
require_stage_success "$ROW_COUNT_VALIDATION_STATUS"
require_stage_success "$SAVE_OUTPUTS_STATUS"

# Once everything has been generated, validated and uploaded,
# run the diff against the latest nightly build.
run_stage PUDL_DIFF_STATUS PUDL_DIFF_DURATION run_pudl_diff

if any_deployment_target_enabled; then
    run_stage TRIGGER_DEPLOYMENT_STATUS TRIGGER_DEPLOYMENT_DURATION trigger_deployment
else
    echo "Skipping deployment trigger: neither GCS nor S3 deployment is enabled."
fi

# Notify Zulip about entire pipeline's success or failure;
if any_stage_failed \
    "$DAGSTER_STATUS" \
    "$UNIT_TEST_STATUS" \
    "$INTEGRATION_TEST_STATUS" \
    "$PIPELINE_TEST_STATUS" \
    "$DATA_VALIDATION_STATUS" \
    "$ROW_COUNT_VALIDATION_STATUS" \
    "$SAVE_OUTPUTS_STATUS" \
    "$PUDL_DIFF_STATUS" \
    "$TRIGGER_DEPLOYMENT_STATUS"; then
    exit 1
fi

echo "Build succeeded!"
