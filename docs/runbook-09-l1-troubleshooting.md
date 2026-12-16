# member-api-v6 — L1 troubleshooting guide

## Initial triage

1. Record the UTC onset, affected operation, observed status and scope of impact. Identify the last successful request or event without collecting its payload.
2. Compare desired and running ECS task counts, deployment events and the latest task probe for `/v6/members/health`. Determine whether the first failure coincided with a new task revision.
3. Correlate member and statistics reads with source database readiness and caller class. Redact address, phone, email and financial attributes from diagnostic samples.

## Profile projections disagree

Visible fields depend on the viewer. For a reported discrepancy, record route, target and caller class and compare redacted field presence rather than copying a full profile.

If the affected state remains ambiguous, escalate to the service on-call with the revision, time window, correlation reference and dependency observations. Route suspected disclosure or incorrect authorization to Security through the restricted incident channel. Leave write retries, replay and rollback with the incident owner.

## Read-only ECS triage

With the production account and region selected, obtain the cluster and service from the linked target. This query returns rollout counts without fetching task environment values.

```bash
aws ecs describe-services --cluster "$ECS_CLUSTER" --services "$ECS_SERVICE" \
  --query 'services[].{desired:desiredCount,running:runningCount,pending:pendingCount,deployments:deployments[].[status,rolloutState,runningCount,desiredCount]}'
```

A healthy primary deployment with continuing business failures directs the investigation to the request or consumer path. Repeated task starts or a failed rollout directs it to the service events, stopped reason and application log stream.

## References and evidence

- [Production task probe](https://github.com/topcoder-platform/member-api-v6/blob/7ad668e4f5da5dd55fdb040dc20c246c199090c6/deploy/prod-healthcheck.json)
- [src/services/MemberService.ts](../src/services/MemberService.ts) · [src/services/MemberTraitService.ts](../src/services/MemberTraitService.ts) · [prisma/schema.prisma](../prisma/schema.prisma)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Production target selection](https://github.com/topcoder-platform/member-api-v6/blob/7ad668e4f5da5dd55fdb040dc20c246c199090c6/deploy/prod.json)
