# Lumectl Clusters PR Stack

Status date: 2026-04-09

This document records the completed migration that made `lumectl clusters` the canonical CLI surface for Lumeflow cluster provisioning and deployment, while keeping `lumecode/actgraph/cluster` as the implementation source of truth.

## Stack-Wide Decisions

1. The user-facing cluster command family is `lumectl clusters` in plural.
2. The real implementation remains under `lumecode/actgraph/cluster`.
3. `lumecode/actgraph/lumectl/clusters` will contain only lumectl-specific parsing, adapter, and response logic.
4. `cluster_cli_bin` is removed at the end of the stack.
5. Profile removal is treated as `lumectl`-wide for this stack, not cluster-only.
6. The implementation-validation PR must pass the local smoke flow through `lumectl clusters`.
7. The final PR must reconcile the long-lived design docs and remove transitional compatibility code.

## Completed PR Order

1. Extract reusable cluster command library.
2. Remove lumectl profile dependency.
3. Add the `lumectl/clusters` adapter package.
4. Make `lumectl` the primary cluster entrypoint.
5. Validate `lumectl clusters` with the local smoke test.
6. Remove transitional compatibility code and reconcile the long-lived design docs.

## Full-Stack Success Condition

- `lumectl clusters` exposes the full supported cluster command family.
- `lumecode/actgraph/cluster` remains the only implementation source of truth for provisioning and deploy logic.
- `lumecode/actgraph/lumectl/clusters` contains adapter logic only and does not fork cluster orchestration behavior.
- `lumectl` no longer depends on the old profile model.
- `cluster_cli_bin` is removed by the end of the stack.
- The local end-to-end flow passes through `lumectl clusters` and the smoke test succeeds.
- `CLUSTER_MANIFEST_BUILDER_DESIGN.md` and `LUMECTL_DESIGN.md` both describe the final shipped behavior accurately.
