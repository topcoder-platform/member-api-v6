# member-api-v6 — Architecture diagram

Owns member profiles, traits, statistics and profile projections. Public profile reads and private member attributes have different disclosure rules.

```mermaid
flowchart LR
    inputNode["Profile and platform clients"] -->|"HTTPS"| serviceNode["member-api-v6 on ECS"]
    serviceNode -->|"store profile traits and statistics"| dep0["PostgreSQL"]
    serviceNode -.->|"publish member changes"| dep1["Bus API"]
```

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

## References and evidence

- [src/services/MemberService.ts](../src/services/MemberService.ts) · [src/services/MemberTraitService.ts](../src/services/MemberTraitService.ts) · [prisma/schema.prisma](../prisma/schema.prisma)
- [Production target selection](https://github.com/topcoder-platform/member-api-v6/blob/7ad668e4f5da5dd55fdb040dc20c246c199090c6/deploy/prod.json)
- [Restricted infrastructure evidence](https://github.com/topcoder-platform/v6-services-iac/blob/dee28e8a34b08f5c049c863f49560f96f01b7ae7/services/member-api-v6/deploy/prod-baseline.json)
