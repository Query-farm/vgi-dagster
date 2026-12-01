<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Dagster Assets, Runs And Checks In DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-dagster/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-dagster/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-dagster/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-dagster?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/dagster/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-dagster</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Dagster](https://dagster.io) as SQL. This worker reads the Dagster GraphQL API of an
open-source `dagster-webserver` (or `dagster dev`) or a Dagster+ deployment and exposes it
as DuckDB tables: the asset graph, materialization history with metadata, asset checks,
partition status, runs and their steps, and the jobs, schedules, sensors and resources
behind them. It is read-only. It never launches, cancels or edits anything.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/dagster/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'dagster' AS dagster (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-dagster@v0.2.0 vgi-dagster-worker'
);

-- How many deployments of each type the organization has
SELECT deployment_type, count(*) AS deployments
FROM dagster.main.deployments
GROUP BY deployment_type
ORDER BY deployment_type;

-- Every code location and whether it loaded
SELECT location_name, load_status, error_message
FROM dagster.main.code_locations
ORDER BY location_name;

-- What each repository defines
SELECT location_name, repository_name, job_count, schedule_count
FROM dagster.main.repositories
ORDER BY location_name, repository_name;
```

## Connect to Dagster

`ATTACH` registers a `dagster` secret type. Create one secret after attaching:

```sql
-- open-source dagster-webserver / dagster dev (usually no auth)
CREATE SECRET dagster_local (TYPE dagster, BASE_URL 'http://localhost:3000');

-- Dagster+ : https://<organization>.dagster.cloud/<deployment>/graphql
CREATE SECRET dagster_plus (
    TYPE dagster, ORGANIZATION 'acme', DEPLOYMENT 'prod', API_TOKEN 'user:...'
);
```

| Field | Meaning |
|---|---|
| `base_url` | Root URL of the web server. GraphQL is at `<base_url>/graphql`. Wins over `organization`. Use it for self-hosted Dagster, a proxy, or Dagster+ under a custom URL. |
| `organization` | Dagster+ organization slug. |
| `deployment` | Dagster+ deployment (default `prod`; branch deployments work). |
| `api_token` | Dagster+ user or agent token, sent as `Dagster-Cloud-Api-Token`. Redacted in `duckdb_secrets()`. |

Keep one `dagster` secret per session; switch instances with `DROP SECRET` / `CREATE SECRET`.
The token is read from the secret on every request and is never written to logs or to the
table-function state that can travel over HTTP.

## Documentation

- **[Orchard: Query Dagster Assets, Runs And Checks In DuckDB](https://query.farm/products/orchard/connectors/dagster/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/dagster/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check          # ruff, mypy, pydoclint, unit tests, SQL tests over stdio/launch/http, vgi-lint
make test-unit      # pytest
make test-sql       # SQL tests through haybarn-unittest against recorded GraphQL
make test-live      # the same SQL tests against a live, freshly seeded dagster-webserver
make fixture-record # re-record test/fixtures/graphql from a freshly seeded dagster-webserver
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
