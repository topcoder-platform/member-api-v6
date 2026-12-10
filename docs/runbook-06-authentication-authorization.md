# member-api-v6 — Authentication and authorization

## Trust decision

Route metadata distinguishes anonymous, human and scoped machine requests. The service also applies ownership and field-level rules for contact data and bulk views.

## Verification

For an authorized test identity, compare the requested operation, caller class and target resource with the policy in the linked implementation. Verify an allowed case and the corresponding denial in a controlled environment. Retain the policy revision and outcome. Omit credentials, raw claims and personal identifiers from audit evidence.

## References and evidence

- [src/routes.ts](../src/routes.ts) · [app-routes.ts](../app-routes.ts) · [src/common/copilotEmailAccess.ts](../src/common/copilotEmailAccess.ts)
- [Data flow and classification](runbook-04-data-classification.md)
