# Helm & Kubectl Applied Object References & Walking Requirements

**ConOps Source:** `docs/plans/2026-12-09-helm-object-references-conops.md`

**Goal:** Provide first-class, bidirectional navigation between Helm releases and their live Kubernetes resources, combining objects declared in the release manifest with dynamic resources carrying Helm labels.

**Stakeholders:** Cluster Operators & DevOps Engineers, Application Developers, Cluster Administrators.

**Constraints:** Spec-as-contract pipeline (OpenAPI 3.1 export + openapi-typescript client), sub-second server-side streaming parsing, graceful degradation for unresolvable/deleted objects, namespace-scoped query support, full-width panel header styling (`border-b bg-card px-4 py-2 shrink-0`).

**Decomposition Tree:** `docs/plans/2026-12-09-helm-object-references/`

---

## System Requirements

### REQ-001: Backend Release Resources Aggregation Endpoint
- **Shall:** The backend server shall expose `GET /api/clusters/{context}/helm/releases/{namespace}/{name}/resources` returning all declared and label-associated Kubernetes objects belonging to the Helm release with their live cluster status.
- **Rationale:** Traces to ConOps §1, §3.1, §3.2, §5.1. Operators require a single structured API to inspect all constituent resources of a Helm release.
- **Parent:** System-level
- **Verification:** Automated integration test (`HelmControllerIT`) — connect mock cluster with a multi-document Helm release secret and matching live objects, invoke `GET /api/clusters/{ctx}/helm/releases/{ns}/{name}/resources`, and assert response code 200 with all constituent resources returned.
- **Status:** Decomposed → `REQ-001/requirements.md`

### REQ-002: Full-Width Resources Sub-Panel Table in Helm Detail View
- **Shall:** The UI single-page application shall render an interactive Resources table sub-panel on the Helm release detail page (`/helm/:namespace/:name`) displaying constituent resources with Kind, Name, Namespace, Status, and direct navigation links to each object's detail page (`/r/:kind/:ns/:name`).
- **Rationale:** Traces to ConOps §3.1, §5.2. Operators need to walk the live objects of a release without leaving the release view or executing manual searches.
- **Parent:** System-level
- **Verification:** Automated UI test (`tools.test.tsx`) — render `<HelmDetailPage />` with mocked resources data, assert the Resources table renders rows, displays status chips, and row links navigate to `/r/:kind/:namespace/:name`.
- **Status:** Implementable

### REQ-003: Bidirectional Navigation from Resource Detail to Helm Release
- **Shall:** The UI resource detail view (`/r/:kind/:namespace/:name`) shall inspect metadata labels and annotations, displaying a clickable `Managed by: Helm (<release>)` link navigating to the owning Helm release detail page, and an inspection affordance when `kubectl.kubernetes.io/last-applied-configuration` is present.
- **Rationale:** Traces to ConOps §3.3, §5.3. Operators inspecting an individual resource need immediate attribution and one-click navigation back to the originating Helm release.
- **Parent:** System-level
- **Verification:** Automated UI test (`DetailPage.test.tsx`) — render `<DetailPage />` with a resource bearing `app.kubernetes.io/managed-by: Helm` and `app.kubernetes.io/instance: my-release`, assert the release link is rendered and targets `/helm/:namespace/my-release`.
- **Status:** Implementable

### REQ-004: OpenAPI Specification Export and Typed Client Generation
- **Shall:** The backend build and documentation harness shall export the OpenAPI 3.1 specification containing the new `/resources` path and generate updated TypeScript type bindings in `ui/src/api/schema.d.ts`.
- **Rationale:** Traces to ConOps §4, §5.1. Spec-as-contract pipeline guarantees zero schema drift between backend controllers and frontend query clients.
- **Parent:** System-level
- **Verification:** Automated script verification — execute `./gradlew :server:exportOpenApiSpec` and `npm run gen:api` in `ui/`, asserting exit code 0 and valid schema generation in `schema.d.ts`.
- **Status:** Implementable

---

## Traceability Matrix

| REQ-ID | ConOps Section | Parent | Verification | Status | File |
|---|---|---|---|---|---|
| REQ-001 | §1, §3.1, §3.2, §5.1 | System-level | `HelmControllerIT` | Decomposed | `REQ-001/requirements.md` |
| REQ-001.1 | §3.2, §5.1 | REQ-001 | `HelmServiceTest` | Implementable | `REQ-001/requirements.md` |
| REQ-001.2 | §3.2, §5.1 | REQ-001 | `HelmServiceIT` | Implementable | `REQ-001/requirements.md` |
| REQ-002 | §3.1, §5.2 | System-level | `tools.test.tsx` | Implementable | (this file) |
| REQ-003 | §3.3, §5.3 | System-level | `DetailPage.test.tsx` | Implementable | (this file) |
| REQ-004 | §4, §5.1 | System-level | `scripts/export-openapi.sh` | Implementable | (this file) |

---

## Phase Gate

| REQ-ID | Gate | Verify | Pass | Fail |
|---|---|---|---|---|
| REQ-001.1 | Manifest parsing unit test | Parse multi-document release YAML in `HelmService` | Declared (kind, name, namespace) tuples extracted cleanly | Parsing throws exception or omits documents |
| REQ-001.2 | Release resources API endpoint | `GET .../releases/{ns}/{name}/resources` against mock cluster | Returns 200 with merged declared and label-matched objects | Returns 404/500 or omits live objects |
| REQ-002 | Resources table sub-panel | Render `<HelmDetailPage />` with mocked release resources | Table displays all resources with links to `/r/:kind/:ns/:name` | Table fails to render or links broken |
| REQ-003 | Bidirectional detail navigation | Render `<DetailPage />` with Helm-labeled resource | Clickable link pointing to `/helm/:namespace/:release` rendered | Badge missing or link targets invalid path |
| REQ-004 | Contract export & client sync | `./gradlew :server:exportOpenApiSpec && npm run gen:api` | `ui/openapi.json` and `schema.d.ts` updated with 0 errors | Build fails or types out of sync |
