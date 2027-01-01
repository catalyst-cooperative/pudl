# `pudl.logging_helpers`

Configure logging for the PUDL package.

## `DEFAULT_DEPENDENCY_LOGLEVELS = {'aiobotocore': logging.WARNING, 'alembic': logging.WARNING, 'arelle': logging.INFO, 'asyncio': logging.INFO, 'boto3': logging.WARNING, 'botocore': logging.WARNING, 'fsspec': logging.INFO, 'google': logging.INFO, 'matplotlib': logging.WARNING, 'numba': logging.WARNING, 'urllib3': logging.INFO}`

## `LogLevel = Literal['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL']`

## `configure_root_logger(logfile=None, loglevel='INFO', dependency_loglevels=None, color_logs=True, propagate=False)`

Configure the root catalystcoop logger.

Parameters:

| Name | Type | Description | Default |
| --- | --- | --- | --- |
| `logfile` | `str \| PathLike[str] \| None` | Path to logfile or None. | `None` |
| `loglevel` | `LogLevel` | Level of detail at which to log. Defaults to `INFO`. | `'INFO'` |
| `dependency_loglevels` | `dict[str, int] \| None` | Dictionary mapping dependency name to desired loglevel. This allows us to filter excessive logs from dependencies. | `None` |
| `color_logs` | `bool` | Whether to emit ANSI color codes. Defaults to `True`. | `True` |
| `propagate` | `bool` | Whether to propagate logs to ancestor loggers. Useful for ensuring that pytest has access to PUDL logs during testing. | `False` |

## `get_logger(name)`

Helper function to append 'catalystcoop' to logger name and return logger.
