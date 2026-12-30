# GitHub Actions checks

I set up GitHub Actions to run the same code checks and tests I run locally.

The [workflow](../.github/workflows/ci.yml) runs on pushes and pull requests to `main`, and can also be started manually. It uses Python 3.12 and Java 21.

| Tool | What it checks |
| --- | --- |
| Ruff | Python code and formatting |
| SQLFluff | SQL syntax and style |
| Pytest | Pipeline behavior using local Spark and sample data |

No Databricks credentials or full datasets are needed. GitHub Actions does not deploy or run the Databricks job.

## Did the checks really work?

On Dec 29, 2026, I created a temporary branch and added a failing test on purpose. The workflow failed as expected, then passed after I removed the failing test.

| Workflow run | Result |
| --- | --- |
| #1 | Initial checks passed |
| #2 | Intentional test failure detected |
| #3 | Checks passed after the fix |
| #4 | Checks passed after merging the pull request |
| #8 | Final documentation and expanded tests passed (1m 6s) |

All 58 local tests passed in 30.89 seconds, and Ruff and SQLFluff passed as well.

This shows that the workflow detects test failures. It does not mean GitHub is configured to prevent every failing pull request from being merged.

[Validation pull request](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/pull/1) · [GitHub Actions history](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions)
