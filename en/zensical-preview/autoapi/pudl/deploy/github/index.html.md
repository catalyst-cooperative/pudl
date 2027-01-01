# `pudl.deploy.github`

Helpers for triggering GitHub Actions workflows from deployment code.

## `logger = get_logger(__name__)`

## `dispatch_github_workflow(repo, workflow_file, ref, token, inputs=None)`

Trigger a workflow\_dispatch event on a GitHub Actions workflow.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `repo` | `str` | GitHub repo in "owner/name" form (e.g. "catalyst-cooperative/pudl"). | *required* |
| `workflow_file` | `str` | Workflow filename (e.g. "zenodo-data-release.yml"). | *required* |
| `ref` | `str` | Git branch or tag to run the workflow from. | *required* |
| `token` | `str` | Bearer token to authenticate to GitHub. | *required* |
| `inputs` | `dict[str, str] \| None` | workflow\_dispatch inputs, if the workflow takes any. | `None` |

## `redeploy_eel_hole(token, environment)`

Redeploy Eel Hole (the PUDL data viewer) with its latest image.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `token` | `str` | the bearer token to authenticate to GitHub. | *required* |
| `environment` | `Literal['staging', 'production']` | redeploy the staging or production Eel Hole. | *required* |
