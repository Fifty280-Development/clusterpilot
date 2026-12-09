package io.github.fifty280.cluster.pilot.helm.dto;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * A Kubernetes object referenced by or associated with a Helm release.
 */
@Schema(description = "A Kubernetes object associated with a Helm release.")
public record HelmReleaseResource(
    @Schema(description = "Kubernetes kind name", example = "Deployment") String kind,
    @Schema(description = "Plural kind identifier used for route navigation", example = "deployments") String pluralKind,
    @Schema(description = "Resource name", example = "my-service") String name,
    @Schema(description = "Resource namespace", example = "default") String namespace,
    @Schema(description = "API version", example = "apps/v1") String apiVersion,
    @Schema(description = "Live status summary", example = "Ready") String status,
    @Schema(description = "Readiness flag", example = "true") boolean ready,
    @Schema(description = "Creation timestamp (ISO-8601)", example = "2026-12-09T17:00:00Z") String age) {}
