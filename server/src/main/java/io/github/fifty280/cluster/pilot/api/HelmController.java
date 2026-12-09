package io.github.fifty280.cluster.pilot.api;

import io.fabric8.kubernetes.client.KubernetesClientException;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.helm.HelmService;
import io.github.fifty280.cluster.pilot.helm.HelmService.ReleaseNotFoundException;
import io.github.fifty280.cluster.pilot.helm.dto.HelmRelease;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseDetail;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseResource;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * REQ-105.3 — helm release reads:
 * {@code GET /api/clusters/{context}/helm/releases} lists the latest revision
 * per release; {@code GET .../releases/{namespace}/{name}} returns merged
 * values, the rendered manifest, and the revision history.
 *
 * <p>The routes live under {@code /api/clusters/{context}/...}, so hosted
 * mode's context-scope interceptor authorizes the caller's context access
 * before anything here runs; an unconnected context surfaces as 404. All
 * endpoints are GETs, so the mutation-policy interceptor never engages.
 */
@Tag(name = "Helm", description = "Release catalog and Helm operations")
@RestController
@RequestMapping("/api/clusters/{context}/helm/releases")
public class HelmController {

  private final HelmService helm;

  public HelmController(HelmService helm) {
    this.helm = helm;
  }

  @Operation(
      summary = "List Helm releases",
      description =
          "Latest revision per Helm release on the context's cluster.")
  @ApiResponses({
    @ApiResponse(responseCode = "200", description = "Release list"),
    @ApiResponse(
        responseCode = "404",
        description =
            "No managed connection for {context} — body is"
                + " {\"error\": \"…\"}")
  })
  @GetMapping
  public List<HelmRelease> list(
      @Parameter(description = "Connected context name")
          @PathVariable
          String context,
      @Parameter(description = "Namespace scope (optional)")
          @RequestParam(required = false)
          String namespace) {
    return helm.list(context, namespace);
  }

  @Operation(
      summary = "Helm release detail",
      description =
          "Merged values, rendered manifest and revision history for"
              + " one release.")
  @ApiResponses({
    @ApiResponse(responseCode = "200", description = "Release detail"),
    @ApiResponse(
        responseCode = "404",
        description =
            "Release not found or no managed connection — body is"
                + " {\"error\": \"…\"}")
  })
  @GetMapping("/{namespace}/{name}")
  public HelmReleaseDetail detail(
      @Parameter(description = "Connected context name")
          @PathVariable
          String context,
      @Parameter(description = "Release namespace")
          @PathVariable
          String namespace,
      @Parameter(description = "Release name") @PathVariable String name) {
    return helm.detail(context, namespace, name);
  }

  @Operation(
      summary = "List Helm release resources",
      description =
          "Constituent Kubernetes objects belonging to a Helm release with live status.")
  @ApiResponses({
    @ApiResponse(responseCode = "200", description = "Constituent resources list"),
    @ApiResponse(
        responseCode = "404",
        description =
            "Release not found or no managed connection — body is"
                + " {\"error\": \"…\"}")
  })
  @GetMapping("/{namespace}/{name}/resources")
  public List<HelmReleaseResource> resources(
      @Parameter(description = "Connected context name")
          @PathVariable
          String context,
      @Parameter(description = "Release namespace")
          @PathVariable
          String namespace,
      @Parameter(description = "Release name") @PathVariable String name) {
    return helm.resources(context, namespace, name);
  }

  @ExceptionHandler(KubernetesClientException.class)
  ResponseEntity<Map<String, String>> clusterError(KubernetesClientException e) {
    int code = e.getCode() > 0 ? e.getCode() : 502;
    return ResponseEntity.status(code).body(Map.of("error", e.getMessage() != null ? e.getMessage() : "Kubernetes API error"));
  }

  @ExceptionHandler({UnknownConnectionException.class, ReleaseNotFoundException.class})
  ResponseEntity<Map<String, String>> notFound(RuntimeException e) {
    return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", e.getMessage()));
  }
}
