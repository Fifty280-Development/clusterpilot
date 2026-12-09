# REQ-001: Backend Release Resources Aggregation Endpoint — Decomposition

**Parent:** The backend server shall expose `GET /api/clusters/{context}/helm/releases/{namespace}/{name}/resources` returning all declared and label-associated Kubernetes objects belonging to the Helm release with their live cluster status.

**Parent File:** `../2026-12-09-helm-object-references-requirements.md`

---

### REQ-001.1: Release Manifest Document Parser
- **Shall:** The system shall parse the multi-document YAML manifest string from a decoded Helm release into an ordered list of declared resource identifiers containing `kind`, `pluralKind`, `name`, `namespace`, and `apiVersion`.
- **Rationale:** Traces to ConOps §3.2, §5.1. Helm releases store their rendered manifest as a multi-document YAML string (`---` separated). The server needs a robust, non-blocking parser to extract all declared Kubernetes resources.
- **Parent:** REQ-001
- **Verification:** Automated unit test (`HelmServiceTest`) — parse multi-document YAML fixtures containing deployments, services, and CRDs, asserting that all declared objects are extracted with correct kind, namespace, and name.
- **Status:** Implementable

### REQ-001.2: Live Cluster Object & Label Correlation
- **Shall:** The system shall correlate the parsed declared resources with live cluster objects, concurrently query for resources matching Helm tracking labels (`app.kubernetes.io/instance=<name>` and `release=<name>`), deduplicate entries, and resolve live status (`Ready`, `Running`, `Pending`, `Failed`, or `Missing`), creation timestamp, and age into a unified `List<HelmReleaseResource>`.
- **Rationale:** Traces to ConOps §1, §3.2, §5.1. Operators need accurate live status of their workloads, including dynamic hook objects and resources created out-of-band under the release's tracking labels.
- **Parent:** REQ-001
- **Verification:** Automated integration test (`HelmControllerIT`) — connect to a mock cluster with a Helm release secret and matching live deployments, invoke `GET .../releases/{ns}/{name}/resources`, and assert that both declared and label-selected resources are returned with active status.
- **Status:** Implementable
