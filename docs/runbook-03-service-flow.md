# member-api-v6 — Service flow

## Processing sequence

1. Resolve a profile by handle or member identifier and apply the route and field-level access rules. Mutations update the corresponding profile, trait or statistics records.
2. Member changes can produce downstream events. Compare the persisted field with the authorized response for the same viewer before interpreting projection differences as data loss.

## Failure at the boundary

Visible fields depend on the viewer. For a reported discrepancy, record route, target and caller class and compare redacted field presence rather than copying a full profile.

Correlate member and statistics reads with source database readiness and caller class. Redact address, phone, email and financial attributes from diagnostic samples.

## References and evidence

- [src/services/MemberService.ts](../src/services/MemberService.ts) · [src/services/MemberTraitService.ts](../src/services/MemberTraitService.ts) · [prisma/schema.prisma](../prisma/schema.prisma)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
