# Continuous Integration

The project uses GitHub Actions for automated code quality
and regression testing.

## Workflow triggers

- Pushes to main
- Pull requests targeting main
- Manual workflow execution

## Automated checks

- Ruff Python linting
- Ruff formatting validation
- SQLFluff with the Databricks dialect
- Pytest with local PySpark and synthetic fixtures

The workflow uses Python 3.12 and Java 21.

Dependencies are managed through pyproject.toml.

## Validation

- Successful CI execution on Ubuntu.
- Deliberate failing test detected in pull request #1.
- Failed workflow returned exit code 1.

CI requires no Databricks credentials, production datasets,
or deployment infrastructure.