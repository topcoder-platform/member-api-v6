# member-api-v6 — Data flow and classification

## Personally identifiable information (PII)

**Profile and contact fields.** Member records include user ID, handle, name and email. Address and phone records can contain street address, city, ZIP or postal code and telephone number. Profile traits can include birth date, education and employment history. A public handle is still an identifier when linked to these records. [schema.prisma](../prisma/schema.prisma) · [MemberTraitService.ts](../src/services/MemberTraitService.ts)

**Financial and profile views.** Financial records link a member ID to an amount and status. Preserve caller-specific field visibility in searches, profile exports and support extracts. Redact contact details and birth dates from diagnostic samples. [schema.prisma](../prisma/schema.prisma) · [MemberService.ts](../src/services/MemberService.ts)

## Data in motion

Resolve a profile by handle or member identifier and apply the route and field-level access rules. Mutations update the corresponding profile, trait or statistics records. Member changes can produce downstream events. Compare the persisted field with the authorized response for the same viewer before interpreting projection differences as data loss.

| Boundary | Data or operation | Handling |
| --- | --- | --- |
| Business data | Public handles and published stats, private addresses, phones, email and financial attributes | Mixed public and restricted member data. |
| Member database | Profile, address, phone, traits and statistics | Keep private contact and financial fields outside public profile projections. |
| Profile readers and exports | Viewer-specific profile fields or published statistics | Validate the requested field set against the caller's relationship to the member. |
| Diagnostic record | Time, operation, status and redacted correlation reference | Internal operational data. Restrict access to any identifier that can be joined back to a person. |
| Authentication boundary | Credentials, tokens and signed capabilities used by this workload | Restricted. Keep values out of URLs shared for support, exports and scan evidence. |

## Persistence and disclosure

Route metadata distinguishes anonymous, human and scoped machine requests. The service also applies ownership and field-level rules for contact data and bulk views.

Use the classifications above as engineering handling guidance. The data owner supplies the applicable retention period and deletion schedule for each production store and export.

## References and evidence

- [prisma/schema.prisma](../prisma/schema.prisma) · [src/services/MemberService.ts](../src/services/MemberService.ts) · [src/services/MemberTraitService.ts](../src/services/MemberTraitService.ts)
- [Architecture diagram](runbook-02-architecture.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
