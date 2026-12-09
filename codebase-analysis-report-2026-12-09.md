# Codebase Analysis Report

**Analysis Context**: General codebase understanding and architectural onboarding  
**Codebase Path**: `C:\Users\e427928\OneDrive - Lockheed Martin US\Workspace\github.com\Fifty280-Development\clusterpilot`  
**Date**: 2026-12-09  

---

## Table of Contents
- [Executive Summary](#executive-summary)
- [Architecture Overview](#architecture-overview)
- [Tech Stack](#tech-stack)
- [Critical Files](#critical-files)
- [Patterns & Conventions](#patterns--conventions)
- [Relationship Map](#relationship-map)
- [Challenges & Risks](#challenges--risks)
- [Recommendations](#recommendations)
- [Analysis Methodology](#analysis-methodology)

---

## Executive Summary

**ClusterPilot** is a unified Kubernetes client application packaged as a single deployable artifact (`clusterpilot.jar`) containing both a Spring Boot 4 backend and an embedded Aptakube-style React 19 single-page application. The architecture cleanly bifurcates into a **Local Mode** (zero-login, loopback-only, filesystem `$KUBECONFIG` reader) and a **Hosted Mode** (fail-closed OIDC authentication, owner-isolated AES credential vault, database persistence). The primary architectural strength is its strict **spec-as-contract pipeline**, where an exported OpenAPI 3.1 schema drives fully-typed frontend API bindings and prevents client-server drift.

---

## Architecture Overview

ClusterPilot is structured into two main tiers inside a monorepo, bridged at build time into an executable Spring Boot JAR:

1. **Backend (`server/`)**: Built on Spring Boot 4.2 (Java 21) utilizing the Fabric8 Kubernetes Client 8.0 on Vert.x 5.2/Netty 4.2. It manages per-context cluster connections, informer caches, WebSocket multiplexing (`/ws`), terminal exec/attach channels, port forwarding, Helm process execution, and mutation protection policies (`MutationPolicyInterceptor`).
2. **Frontend (`ui/`)**: A dense, keyboard-accessible React 19 SPA built with Vite, Tailwind CSS v4, and Radix UI. It employs TanStack Table for high-density resource browsing, TanStack Query for server-state caching (invalidated in real time via WebSocket watch deltas), CodeMirror for YAML editing and diffs, and xterm.js for interactive pod exec/attach terminals.
3. **Artifact Bundling**: Rather than requiring Node in production or standard Java builds, the compiled Vite SPA bundle (`ui/dist`) is tracked in Git and copied into `classpath:/static` during Gradle's `processResources`. A nodeless Gradle build (`./gradlew :server:bootJar`) can package the complete self-contained binary.

```mermaid
flowchart TD
    subgraph Browser["Browser / Client Layer"]
        UI[React 19 SPA Workbench]:::primary
        Term[xterm.js Terminal]:::primary
        Editor[CodeMirror YAML Editor]:::primary
    end

    subgraph Server["Spring Boot 4 Application (clusterpilot.jar)"]
        direction TB
        Static[Static Resource Handler /static]:::neutral
        Security{Security Gate<br/>Local vs Hosted OIDC}:::secondary
        RestAPI[Springdoc OpenAPI REST Controllers]:::secondary
        WSHub[WatchHub WebSocket Handler /ws]:::secondary
        Policy[MutationPolicyInterceptor & ProtectedContextGuard]:::warning
        ConnMgr[ClusterConnectionManager]:::secondary
        Informer[InformerDeltaBridge & Watchers]:::secondary
        Vault[(CredentialVault JPA / H2 or Postgres)]:::neutral
    end

    subgraph Kubernetes["Target Infrastructure"]
        APIServer[Kubernetes API Server]:::success
        KubeletExec[Kubelet Exec / Attach Stream]:::success
        Prom[Prometheus Metrics Service]:::success
        HelmCli[Helm CLI Binary]:::neutral
    end

    UI -->|Static Asset Fetch| Static
    UI -->|HTTP /api/**| Security
    UI -->|WebSocket /ws| Security
    Security --> RestAPI
    Security --> WSHub
    RestAPI --> Policy
    Policy --> ConnMgr
    WSHub --> ConnMgr
    ConnMgr --> Informer
    Security -. Hosted Mode .-> Vault
    ConnMgr -->|Fabric8 Client| APIServer
    WSHub -->|Direct Spdy/WS Pipe| KubeletExec
    RestAPI -->|Service Proxy / PromQL| Prom
    RestAPI -->|Process Execution| HelmCli

    classDef primary fill:#dbeafe,stroke:#2563eb,color:#000
    classDef secondary fill:#f3e8ff,stroke:#7c3aed,color:#000
    classDef neutral fill:#f3f4f6,stroke:#6b7280,color:#000
    classDef warning fill:#fef3c7,stroke:#d97706,color:#000
    classDef success fill:#dcfce7,stroke:#16a34a,color:#000
```

---

## Tech Stack

| Category | Technology | Version | Role |
|---|---|---|---|
| Runtime / Language | Java (JDK) | 21 | Backend runtime platform |
| Framework | Spring Boot | 4.2.0 | Application framework, dependency injection, WebMVC |
| K8s Client | Fabric8 Kubernetes Client | 8.0.0 | Cluster communication, informers, mock test servers |
| Networking / Reactive | Vert.x / Netty | 5.2 / 4.2.18.Final | Underlying asynchronous network transport |
| API Specification | Springdoc OpenAPI | 3.2.1 | OpenAPI 3.1 specification generation and Swagger UI |
| Frontend Library | React | 19.2.3 | Single-page application user interface |
| Build Tooling | Vite & Gradle | 6.3.0 / 9.9.3 | Frontend bundling and JVM project orchestration |
| Styling | Tailwind CSS | 4.1.18 | Utility-first responsive design styling |
| State Management | TanStack Query & Zustand | 5.108 / 5.0.9 | Server cache synchronization & client shell state |
| Table Data Grid | TanStack Table | 9.3.1 | High-density sortable, filterable resource tables |
| Terminal Emulation | xterm.js | 6.0.0 | Interactive in-browser exec/attach terminal sessions |
| Code & YAML Editing | CodeMirror | 6.x / 4.25 (react) | Manifest inspection, live diffing, and editing |
| Packaging & Distribution | jlink + jpackage | JDK 21 | Native desktop installers (`.dmg`, `.pkg`, `.exe`, `.deb`) |

---

## Critical Files

| File | Purpose | Relevance |
|---|---|---|
| `server/src/main/java/.../cluster/ClusterConnectionManager.java` | Manages per-context Kubernetes clients, session life cycles, health checks, and reconnect backoffs. | **High** |
| `server/src/main/java/.../watch/WatchHub.java` | Central WebSocket server dispatching informers, pod logs, exec streams, and attach channels. | **High** |
| `server/src/main/java/.../action/MutationPolicyInterceptor.java` | Enforces read-only, warn, and protected mutation safety guards before write APIs run. | **High** |
| `server/src/main/java/.../action/ActionService.java` | Implements imperative cluster quick-actions (restart, scale, delete, label, set-image, rollback). | **High** |
| `ui/src/App.tsx` | UI shell entry point, client-side routing, WebSocket provider setup, and lazy route definitions. | **High** |
| `ui/src/api/client.ts` | Type-safe REST client instantiated via `openapi-fetch` backed by `schema.d.ts`. | **High** |
| `ui/src/lib/watch-delta.ts` | Translates WebSocket delta frames into TanStack Query cache invalidations. | **High** |
| `server/build.gradle` | Root build definition handling embedded UI packaging, OpenAPI export, and jpackage installers. | **Medium** |
| `scripts/README.md` & `scripts/check-docs.sh` | Machine-checked verification harness specification ensuring docs never drift from flags/code. | **Medium** |

### File Details

#### `ClusterConnectionManager.java`
- **Key exports**: Lifecycle methods (`connect`, `disconnect`, `session`), connection event listeners (`addConnectionListener`).
- **Core logic**: Coordinates multi-tenant connections keyed by `(owner, context)`. Resolves kubeconfigs via `FileSystemCredentialSource` (local mode) or `CredentialVault` (hosted mode). Runs initial cluster readiness probes and recurring health checks with exponential backoff on disconnect.
- **Connections**: Depended on by almost all controllers (`ResourcesController`, `ActionsController`, `HelmController`, etc.) and `WatchHub`.

#### `WatchHub.java`
- **Key exports**: WebSocket message routing, subscription lifecycle hooks, channel policies.
- **Core logic**: Wildcard matches inbound subscription filters (e.g. `cluster.resources.*`), serializes frame delivery across tenant-scoped sessions, and acts as the bridge for bidirectional streaming (such as container exec standard I/O).
- **Connections**: Bridge between `InformerDeltaBridge`, `LogService`, `ExecService`, and frontend `KvSocket`.

#### `MutationPolicyInterceptor.java`
- **Key exports**: Spring HandlerInterceptor implementation.
- **Core logic**: Inspects HTTP methods (POST, PUT, PATCH, DELETE) against the active cluster context's protection tier (`READ_ONLY`, `PROTECTED`, `UNPROTECTED`). Rejects mutations with HTTP 403 `mutation_denied` unless an unlock grant is provided.
- **Connections**: Registered in `PolicyWebConfig`, protecting all `/api/clusters/**` write endpoints.

---

## Patterns & Conventions

### Code Patterns
- **Spec-as-Contract**: The server exports OpenAPI JSON via `./gradlew :server:exportOpenApiSpec` to `ui/openapi.json`. Frontend types are strictly code-generated using `openapi-typescript` into `ui/src/api/schema.d.ts`. Manual REST typing is prohibited.
- **Fail-Closed Hosted Configuration**: In `application-hosted.yml`, security parameters (OIDC issuer, client secrets, vault encryption keys) fail boot immediately if missing, preventing accidental insecure exposure.
- **Awaited Polling in Tests**: Asynchronous assertions in integration tests use `TestClusterSupport.await()` rather than thread sleeps to avoid timing flakes against Fabric8 mock servers.
- **Committed UI Dist**: The frontend build artifact `ui/dist` is tracked in version control, guaranteeing that Java developers without Node/npm installed can build the runnable JAR cleanly.

### Naming Conventions
- **Browser LocalStorage**: Namespaced under `clusterpilot:*` (e.g., `clusterpilot:prefs`, `clusterpilot:tabs`).
- **Java Packages**: Standardized under `io.github.fifty280.cluster.pilot.*`.
- **Test Suffixes**: Unit tests strictly use `*Test.java` (executed via `./gradlew :server:test`), while integration tests against mock clusters use `*IT.java` (executed via `./gradlew :server:integrationTest`).

---

## Relationship Map

```mermaid
flowchart LR
    subgraph UI_State["UI State & Client"]
        RQ[TanStack Query Cache]:::primary
        WS[KvSocket WebSocket]:::primary
        Store[Zustand Stores]:::primary
    end

    subgraph Backend_Core["Backend Core Services"]
        WH[WatchHub]:::secondary
        CCM[ClusterConnectionManager]:::secondary
        ACT[ActionService]:::secondary
        POL[MutationPolicyInterceptor]:::secondary
    end

    subgraph Target["Cluster Target"]
        INF[Informer Cache]:::success
        API[Kubernetes API]:::success
    end

    WS -->|Subscribe / Frames| WH
    WH -->|Delta Invalidation| WS
    WS -->|Invalidate Queries| RQ
    RQ -->|Fetch Updated Data| CCM
    ACT -->|Execute Mutations| POL
    POL -->|Allow Validated Write| CCM
    CCM -->|Maintain Informers| INF
    CCM -->|Execute REST/Patch| API
    INF -->|Forward Resource Delta| WH

    classDef primary fill:#dbeafe,stroke:#2563eb,color:#000
    classDef secondary fill:#f3e8ff,stroke:#7c3aed,color:#000
    classDef success fill:#dcfce7,stroke:#16a34a,color:#000
```

---

## Challenges & Risks

| Challenge | Severity | Impact |
|---|---|---|
| **Stale Embedded UI Drift** | High | Because `ui/dist` is committed to git, developers making changes in `ui/src` can easily forget to run `npm run build`, causing the packaged Spring Boot JAR to serve stale frontend code. |
| **Node.js Environment Absence** | Medium | The local development environment currently lacks `node_modules` inside `ui/`, meaning frontend tests (`vitest`) and typechecks cannot run until `npm ci` is executed. |
| **Java Toolchain Mismatch** | Low | The system `java` points to OpenJDK 11 while ClusterPilot requires Java 21; Gradle manages the toolchain automatically, but direct `java -jar` invocations on host shell requires JDK 21 on PATH. |
| **Concurrent Mock Server Starvation in ITs** | Medium | CI and local runs can hit timeouts on Fabric8 mock web servers during heavy parallel execution; Gradle is configured to `maxParallelForks = 1` with a 60s timeout to mitigate this. |

---

## Recommendations

1. **Automate UI Dist Verification in CI** _(addresses: Stale Embedded UI Drift)_: Ensure CI runs a check verifying that `git diff --exit-code ui/dist` is clean after running `npm run build`, failing pull requests that modify UI source without updating the committed dist.
2. **Install UI Dependencies for Local Verification** _(addresses: Node.js Environment Absence)_: Run `npm ci` inside `ui/` when doing frontend work so `npm run test`, `npm run typecheck`, and `npm run lint` can execute in development loops.
3. **Verify Host Java 21 Availability** _(addresses: Java Toolchain Mismatch)_: Ensure environment variables or SDKMAN point to a JDK 21 runtime if launching `clusterpilot.jar` directly outside Gradle.
4. **Preserve Serial Integration Test Execution** _(addresses: Concurrent Mock Server Starvation in ITs)_: Retain `maxParallelForks = 1` in `server/build.gradle` for `integrationTest` to prevent flakiness in connection probe lifecycle assertions.

---

## Analysis Methodology

- **Synthesis**: Codebase explored through direct file discovery, configuration audits (`build.gradle`, `package.json`, `application*.yml`), ConOps specs (`docs/plans/`), and service inspection across backend and frontend layers.
- **Scope**: Full repository (`server/`, `ui/`, `scripts/`, `packaging/`, `docs/plans/`).
- **Config files detected**: `server/build.gradle`, `ui/package.json`, `ui/vite.config.ts`, `server/src/main/resources/application*.yml`, `gradle/wrapper/gradle-wrapper.properties`.
