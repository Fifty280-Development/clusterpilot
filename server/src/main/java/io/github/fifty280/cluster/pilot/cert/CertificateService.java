package io.github.fifty280.cluster.pilot.cert;

import io.github.fifty280.cluster.pilot.action.dto.ActionResult;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequest;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequestCondition;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequestConditionBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.http.HttpRequest;
import io.fabric8.kubernetes.client.http.HttpResponse;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * REQ-911 — the {@code kubectl certificate approve|deny} equivalents:
 * records an {@code Approved} or {@code Denied} entry in a
 * {@code certificates.k8s.io/v1} CertificateSigningRequest's {@code
 * status.conditions} by merge-patching the CSR's {@code approval}
 * subresource — never the main resource, which a real API server would not
 * let a status write through.
 *
 * <p>The flow mirrors kubectl: read the CSR (404 when absent), refuse a CSR
 * that already carries an {@code Approved} or {@code Denied} condition
 * ({@code status: True}) with a 409, then PATCH {@code
 * /apis/certificates.k8s.io/v1/certificatesigningrequests/{name}/approval}
 * with the full resulting conditions list — a JSON merge patch replaces
 * arrays wholesale, so existing conditions are carried through alongside
 * the new decision.
 *
 * <p>The new condition is {@code {type, status: True, reason, message,
 * lastUpdateTime, lastTransitionTime}}; an absent body falls back to
 * kubectl-style defaults ({@code ClusterPilotApprove}/{@code ClusterPilotDeny}).
 *
 * <p>Protected/read-only enforcement is <em>not</em> done here —
 * {@code MutationPolicyInterceptor} guards every POST under {@code
 * /api/clusters/**} before a handler runs. API-server errors surface via
 * {@link UpstreamException} carrying the server's status and message
 * verbatim; the controller mirrors 4xx and maps anything else to 502.
 */
@Service
public class CertificateService {

  /** The API path prefix for certificates.k8s.io/v1 CSRs (masterUrl ends in '/'). */
  private static final String CSR_API = "apis/certificates.k8s.io/v1/certificatesigningrequests/";

  /** JSON for the merge-patch body and for echoing existing conditions. */
  private static final ObjectMapper JSON = KubeJson.MAPPER;

  /** Merge-patch content type — the only patch that survives a conditions list append. */
  private static final String MERGE_PATCH = "application/merge-patch+json";

  /** Bound on the approval PATCH round-trip. */
  private static final Duration PATCH_TIMEOUT = Duration.ofSeconds(30);

  private final ClusterConnectionManager connections;

  public CertificateService(ClusterConnectionManager connections) {
    this.connections = connections;
  }

  /** The named CSR does not exist on the cluster — 404. */
  public static class CsrNotFoundException extends RuntimeException {
    public CsrNotFoundException(String name) {
      super("unknown certificate signing request: " + name);
    }
  }

  /** The CSR already carries an Approved or Denied condition — 409. */
  public static class AlreadyDecidedException extends RuntimeException {
    public AlreadyDecidedException(String name, String decision) {
      super(
          "certificate signing request "
              + name
              + " is already "
              + decision.toLowerCase(java.util.Locale.ROOT));
    }
  }

  /**
   * An upstream API-server failure, status and message preserved verbatim —
   * the controller mirrors 4xx onto the response, anything else → 502.
   */
  public static class UpstreamException extends RuntimeException {
    private final int status;

    public UpstreamException(int status, String message) {
      super(message);
      this.status = status;
    }

    public int status() {
      return status;
    }
  }

  /** Approve: append {@code {type: Approved, status: True, …}} via the approval subresource. */
  public ActionResult approve(String context, String name, String reason, String message) {
    return decide(context, name, "Approved", reason, message);
  }

  /** Deny: append {@code {type: Denied, status: True, …}} via the approval subresource. */
  public ActionResult deny(String context, String name, String reason, String message) {
    return decide(context, name, "Denied", reason, message);
  }

  private ActionResult decide(
      String context, String name, String decision, String reason, String message) {
    KubernetesClient client = client(context);
    CertificateSigningRequest csr = fetch(client, name);
    List<CertificateSigningRequestCondition> conditions = conditionsOf(csr);
    for (CertificateSigningRequestCondition condition : conditions) {
      if (("Approved".equals(condition.getType()) || "Denied".equals(condition.getType()))
          && "True".equals(condition.getStatus())) {
        throw new AlreadyDecidedException(name, condition.getType());
      }
    }
    String verb = "Approved".equals(decision) ? "approve" : "deny";
    String defaultReason = "Approved".equals(decision) ? "ClusterPilotApprove" : "ClusterPilotDeny";
    String defaultMessage =
        "This CSR was " + decision.toLowerCase(java.util.Locale.ROOT) + " via ClusterPilot.";
    String now = Instant.now().toString();
    conditions.add(
        new CertificateSigningRequestConditionBuilder()
            .withType(decision)
            .withStatus("True")
            .withReason(reason == null || reason.isBlank() ? defaultReason : reason)
            .withMessage(message == null || message.isBlank() ? defaultMessage : message)
            .withLastUpdateTime(now)
            .withLastTransitionTime(now)
            .build());
    patchApproval(client, name, conditions);
    return ActionResult.success(
        verb,
        "certificatesigningrequests",
        null,
        name,
        "certificatesigningrequest " + name + " " + decision.toLowerCase(java.util.Locale.ROOT));
  }

  // ------------------------------------------------------------------ internals

  private KubernetesClient client(String context) {
    ClusterSession session =
        connections
            .session(context)
            .orElseThrow(() -> new UnknownConnectionException(context));
    return session.client();
  }

  /** The CSR must exist — a missing one is a 404, not an upstream failure. */
  private static CertificateSigningRequest fetch(KubernetesClient client, String name) {
    try {
      CertificateSigningRequest csr =
          client.certificates().v1().certificateSigningRequests().withName(name).get();
      if (csr == null) {
        throw new CsrNotFoundException(name);
      }
      return csr;
    } catch (KubernetesClientException e) {
      if (e.getCode() == 404) {
        throw new CsrNotFoundException(name);
      }
      throw upstream(e.getCode(), message(e));
    }
  }

  private static List<CertificateSigningRequestCondition> conditionsOf(
      CertificateSigningRequest csr) {
    if (csr.getStatus() == null || csr.getStatus().getConditions() == null) {
      return new ArrayList<>();
    }
    return new ArrayList<>(csr.getStatus().getConditions());
  }

  /**
   * Merge-patches {@code status.conditions} on the CSR's {@code approval}
   * subresource through the session client's HTTP stack (auth + TLS
   * handled). Fabric8's public DSL exposes no patch-on-subresource, so the
   * PATCH goes out raw — the same pattern {@code MetricsService} uses for
   * metrics.k8s.io GETs. A merge patch replaces the conditions array
   * wholesale, hence the full resulting list is sent.
   */
  private static void patchApproval(
      KubernetesClient client, String name, List<CertificateSigningRequestCondition> conditions) {
    ObjectNode patch = JSON.createObjectNode();
    patch.putObject("status").set("conditions", JSON.valueToTree(conditions));
    HttpRequest request =
        client
            .getHttpClient()
            .newHttpRequestBuilder()
            .uri(client.getConfiguration().getMasterUrl() + CSR_API + name + "/approval")
            .patch(MERGE_PATCH, patch.toString())
            .build();
    HttpResponse<String> response;
    try {
      response =
          client
              .getHttpClient()
              .sendAsync(request, String.class)
              .get(PATCH_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw upstream(500, "approval patch interrupted");
    } catch (Exception e) {
      throw upstream(502, "approval patch failed: " + e.getMessage());
    }
    if (!response.isSuccessful()) {
      throw upstream(response.code(), statusMessage(response));
    }
  }

  /** The API server's Status.message where present, else a generic failure note. */
  private static String statusMessage(HttpResponse<String> response) {
    try {
      String body = response.body();
      if (body != null && !body.isBlank()) {
        JsonNode parsed = JSON.readTree(body);
        JsonNode message = parsed.get("message");
        if (message != null && message.isString()) {
          return message.asString();
        }
      }
    } catch (Exception ignored) {
      // a non-Status error body — fall through to the generic message
    }
    return "approval patch failed (HTTP " + response.code() + ")";
  }

  private static UpstreamException upstream(int status, String message) {
    return new UpstreamException(status, message);
  }

  private static String message(KubernetesClientException e) {
    return e.getMessage() != null ? e.getMessage() : "cluster error";
  }
}
