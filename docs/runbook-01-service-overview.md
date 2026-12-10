# member-api-v6 — Service overview

Owns member profiles, traits, statistics and profile projections. Public profile reads and private member attributes have different disclosure rules.

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

Reviewed against [`develop@3590752d`](https://github.com/topcoder-platform/member-api-v6/tree/3590752ddd959a024632507e1eb319b52b519131) and [`master@7ad668e4`](https://github.com/topcoder-platform/member-api-v6/tree/7ad668e4f5da5dd55fdb040dc20c246c199090c6) on 10 December 2026. The release job identifies the artifact deployed for a particular run.

## Runbook

- [Architecture diagram](runbook-02-architecture.md)
- [Service flow](runbook-03-service-flow.md)
- [Data flow and classification](runbook-04-data-classification.md)
- [API and Swagger reference](runbook-05-api-reference.md)
- [Authentication and authorization](runbook-06-authentication-authorization.md)
- [Secrets and certificate management](runbook-07-secrets-certificates.md)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
- [Vulnerability and patch management](runbook-12-vulnerability-patch-management.md)
- [Known risks and security exceptions](runbook-13-risks-exceptions.md)

## References and evidence

- [README.md](../README.md) · [.nvmrc](../.nvmrc)
- [Production workflow](https://github.com/topcoder-platform/member-api-v6/blob/7ad668e4f5da5dd55fdb040dc20c246c199090c6/.circleci/config.yml) · [Production target selection](https://github.com/topcoder-platform/member-api-v6/blob/7ad668e4f5da5dd55fdb040dc20c246c199090c6/deploy/prod.json) · [Production deployment job](https://app.circleci.com/workflow/c381c1cf-d581-4f8b-bac8-35300f75df7b/job/2e621789-8450-4bd8-be1d-1d3ba8626505) · [Merged production PR](https://github.com/topcoder-platform/member-api-v6/pull/198)
