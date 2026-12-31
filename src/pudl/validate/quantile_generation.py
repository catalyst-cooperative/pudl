"""Keep track of how our quantile constraints were generated.

The ``generate-quantile-constraints`` agent skill tells agents how to write our
``expect_quantile_constraints`` dbt tests, and the tests record which version they used.
"""

import subprocess  # noqa: S404
from pathlib import Path

SKILL_NAME = "generate-quantile-constraints"


def get_skill_version(checkout: Path) -> str | None:
    """Get the time when the skill was last committed, which we use as its version.

    This is the author date, because rebasing doesn't change it. Returns None if it hasn't
    been committed.
    """

    def git(*args: str) -> str:
        return subprocess.run(  # noqa: S603
            ["git", *args, "--", f"skills/{SKILL_NAME}"],  # noqa: S607
            cwd=checkout,
            check=False,
            capture_output=True,
            text=True,
        ).stdout.strip()

    version = git("log", "-1", "--format=%aI")
    if version and git("status", "--porcelain"):
        version += " (modified)"
    return version or None
