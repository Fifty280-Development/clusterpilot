# ConOps — Helm & Kubectl Applied Object References & Walking

Date: 2026-12-09 · Status: Approved by user

## 1. Problem Statement

When inspecting a Helm release in ClusterPilot, operators can view release revisions, effective values, and raw manifest YAML, but cannot see or walk the live Kubernetes objects that belong to the release (Deployments, StatefulSets, DaemonSets, Services, ConfigMaps, Secrets, Ingresses, etc.).

To inspect whether constituent pods are running, services are healthy, or deployments have progressed, operators are currently forced to switch views, filter the sidebar, and search across namespaces manually. Furthermore, when viewing individual Kubernetes resources on their detail pages (`/r/:kind/:ns/:name`), there is no indication or reciprocal link showing which Helm release or deployment manifest originated the object. Operators require first-class, bidirectional navigation between Helm releases and their live Kubernetes resources, combining objects declared in the release manifest with dynamic resources carrying Helm labels.

## 2. Stakeholders / Users

- **Cluster Operators & DevOps Engineers**: Require inspection of health, rollout state, and constituent resources of Helm releases and applied workloads in a single unified view without jumping between multiple tools or custom scripts.
- **Developers & Application Owners**: Require verification of which Kubernetes objects were created by their Helm chart, confirmation of manifest-to-live parity, and navigation from an individual crashing pod or failing service back to its parent release.
- **Cluster Administrators**: Operating in local desktop mode or multi-tenant hosted mode with RBAC controls, ensuring that object discovery and cross-links respect the user's namespace permissions and cluster connection state.

## 3. Operational Scenarios

1. **Walking Constituent Objects from a Helm Release**:
   - An operator opens `Tools -> Helm` and clicks a release (e.g. `argocd` or `compass-data`) to open its detail page (`/helm/:namespace/:name`).
   - A dedicated **Resources** sub-panel renders an interactive table of all constituent objects (Kind, Name, Namespace, Status, Age).
   - The user clicks on any row (e.g. `Deployment/argocd-server`) to navigate directly to that object's full DetailPage (`/r/deployments/argocd/argocd-server`).

2. **Discovering Both Declared and Labeled Resources**:
   - The server parses the multi-document YAML manifest stored in the release secret to enumerate all declared resources (`apiVersion`, `kind`, `metadata.name`, `metadata.namespace`).
   - Concurrently, the server queries the cluster for resources stamped with Helm tracking labels (`app.kubernetes.io/instance=<name>` and `release=<name>`).
   - The list merges both sets, deduplicating keys so that static manifest declarations, dynamic hook resources, and runtime-managed objects all appear in the catalog.

3. **Navigating Back from an Individual Resource (Bidirectional)**:
   - When viewing an individual resource DetailPage (`/r/:kind/:ns/:name`), the Metadata section inspects `labels` and `annotations`.
   - If `app.kubernetes.io/managed-by: Helm` or `release` labels are present, a clickable badge `Managed by: Helm (<release-name>)` is displayed, linking directly back to `/helm/<namespace>/<release-name>`.
   - If `kubectl.kubernetes.io/last-applied-configuration` is present, a `Last Applied` toggle button displays the original applied configuration diff.

## 4. Constraints & Assumptions

- **Spec-as-Contract Pipeline**: All backend additions (`GET /api/clusters/{ctx}/helm/releases/{ns}/{name}/resources`) shall be fully annotated with OpenAPI 3.1 annotations and exported into `ui/openapi.json` via `./gradlew :server:exportOpenApiSpec` to generate typed TypeScript interfaces.
- **Performance & Streaming Bounds**: Helm manifests can be multi-megabytes (e.g. 2–5 MB). Parsing shall be performed server-side with bounded stream reading, utilizing cached informer data rather than issuing blocking per-resource network round-trips.
- **Fail-Safe Graceful Degradation**: If an object declared in a Helm manifest was deleted from the cluster by an operator out-of-band, it shall still appear in the list marked with status `Missing / Not Found`, rather than failing the entire query.
- **RBAC Sensitivity**: If the user lacks cluster-wide permissions, the query shall honor the release's target namespace, and individual resource resolution errors shall degrade gracefully rather than returning HTTP 500.
- **UI Invariant Parity**: All newly created or updated panels shall follow the full-width header pattern (`border-b bg-card px-4 py-2 shrink-0`) and maintain strict WCAG accessibility and dark-theme contrast standards.

## 5. Design Decisions

1. **Backend Aggregation Endpoint (`GET /api/clusters/{ctx}/helm/releases/{namespace}/{name}/resources`)**:
   - Implemented in `HelmController` and `HelmService`.
   - Parses the latest release revision's YAML manifest documents using Jackson's `YAMLMapper` to extract declared `(kind, namespace, name)` references.
   - Merges these references with live cluster resources matching `app.kubernetes.io/instance=<name>` and `release=<name>`.
   - Resolves live status, readiness, and creation time from the session client / informer cache.
   - Returns a structured DTO list: `List<HelmReleaseResource>` containing `kind`, `pluralKind`, `name`, `namespace`, `status`, `ready`, and `age`.

2. **Full-Width "Resources" Table Sub-Panel in `HelmDetailPage`**:
   - Rendered directly inside `HelmDetailPage.tsx` above or alongside the History and Values sections.
   - Formatted with full-width headers (`border-b bg-card px-4 py-2 shrink-0`) matching the workbench styling.
   - Includes sorting, column filtering, and interactive row clicks navigating directly to `/r/:kind/:namespace/:name`.
   - Displays clear status badges (`Ready`, `Running`, `Pending`, `Missing`).

3. **Bidirectional Navigation on Resource `DetailPage`**:
   - In `DetailPage.tsx`, inspects `metadata.labels` for `app.kubernetes.io/instance`, `release`, and `app.kubernetes.io/managed-by: Helm`.
   - When detected, renders a clickable link `Managed by: Helm (<release-name>)` in the Metadata section directing the user back to `/helm/:namespace/:releaseName`.
   - When `kubectl.kubernetes.io/last-applied-configuration` annotation is present, renders a "Last Applied" inspection toggle.

## 6. Quality Attributes

- **Performance**: Manifest parsing and live resource correlation shall execute in sub-second response times on average releases, and stream parsing shall cap memory expansion without buffering gigabytes.
- **Resilience & Fault Tolerance**: Partial cluster discovery failures or missing CRDs in the manifest shall not abort the request; unresolvable or deleted resources shall degrade gracefully to a "Missing / Deleted" status badge.
- **Type Safety**: End-to-end typed contracts via OpenAPI 3.1 generation; zero untyped `any` or manual schema drift between Spring Boot controllers and Vite React components.
- **Usability & Cohesion**: Sub-panel layouts shall follow the standardized `border-b bg-card px-4 py-2 shrink-0` header styling, with keyboard navigability, clear table sorting, and accessible contrast.
