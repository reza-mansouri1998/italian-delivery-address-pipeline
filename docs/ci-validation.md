# Continuous Integration

The project uses GitHub Actions for automated code quality and regression
testing. The workflow uses Python 3.12 and Java 21 on Ubuntu. Dependencies
and tool configuration are managed through `pyproject.toml`.

## Workflow triggers

- Pushes to main
- Pull requests targeting main
- Manual workflow execution

## Automated checks

- Ruff Python linting
- Ruff formatting validation
- SQLFluff with the Databricks dialect
- Pytest with local PySpark and synthetic fixtures

CI requires no Databricks credentials, full datasets or deployment
infrastructure. Managed Delta and Lakeflow publication behaviors are
validated separately on Databricks; CI does not deploy the pipeline.

## Observed positive and negative validation

On December 29, 2026, the workflow was deliberately tested using a temporary
branch and pull request. No failing test was retained in the final tree.

| Workflow run | Event | Observed result |
| --- | --- | --- |
| #1 | Initial CI workflow pushed to main | Success |
| #2 | Pull request #1 with an intentional failing test | Failure; automated tests returned exit code 1 |
| #3 | Intentional failure removed and PR updated | Success |
| #4 | Pull request merged into main | Success |
| #5 | Parameterized Databricks job documentation | Success |
| #6 | Spark execution and performance documentation | Success |

The intentional test failure was introduced on branch
`ci/verify-quality-gate`, then removed in the corrective commit.
The pull request was merged with a passing check and the temporary branch
was deleted. The local main branch was synchronized after the merge.

- [Validation pull request #1](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/pull/1)
- [CI workflow history](https://github.com/reza-mansouri1998/italian-delivery-address-pipeline/actions)

The failure-and-recovery sequence demonstrates that CI detects automated
test failures. This evidence does not, by itself, establish that branch
protection is configured to prevent every failing pull request from being
merged; repository protection is separate from the workflow.
