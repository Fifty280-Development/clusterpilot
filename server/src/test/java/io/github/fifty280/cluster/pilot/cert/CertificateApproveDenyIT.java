package io.github.fifty280.cluster.pilot.cert;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.await;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.sourceOf;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.fabric8.kubernetes.api.model.StatusBuilder;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequest;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequestBuilder;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequestCondition;
import io.fabric8.kubernetes.api.model.certificates.v1.CertificateSigningRequestConditionBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMixedDispatcher;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import io.fabric8.mockwebserver.Context;
import io.fabric8.mockwebserver.MockWebServer;
import io.fabric8.mockwebserver.ServerRequest;
import io.fabric8.mockwebserver.ServerResponse;
import io.fabric8.mockwebserver.http.Dispatcher;
import io.fabric8.mockwebserver.http.MockResponse;
import io.fabric8.mockwebserver.http.RecordedRequest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;

/**
 * REQ-911 — the {@code kubectl certificate approve|deny} endpoints:
 * {@code POST /api/clusters/{ctx}/certificates/{name}/approve|deny} merge-
 * patch the CSR's {@code status.conditions} with an {@code Approved} /
 * {@code Denied} condition through the {@code approval} subresource.
 *
 * <p>Wire-level gates against the mock API server: the PATCH hits {@code
 * /apis/certificates.k8s.io/v1/certificatesigningrequests/{name}/approval}
 * carrying the full resulting conditions list (existing + new — merge patch
 * replaces arrays wholesale). A CSR already carrying an Approved/Denied
 * condition answers 409; an unknown CSR or context answers 404; the POSTs
 * are auto-gated by {@code MutationPolicyInterceptor} (read-only → 403
 * {@code mutation_denied}); upstream 4xx are mirrored, other upstream
 * failures become 502.
 *
 * <p>The mock's CRUD dispatcher does not know the {@code approval}
 * subresource — the mixed dispatcher answers PATCHes to it from expectation
 * stubs (the {@code DebugContainerIT} pattern) while the request bodies are
 * asserted via {@link #REQUEST_BODIES}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class CertificateApproveDenyIT {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds(10);

  private static KubernetesMockServer cluster;

  /**
   * Request bodies keyed {@code "METHOD path"}, captured <em>before</em> the
   * dispatcher consumes them — its dispatch drains the shared body buffer
   * (the {@code ActionServiceIT} pattern).
   */
  private static final Map<String, String> REQUEST_BODIES = new ConcurrentHashMap<>();

  /**
   * Snapshots each request body via the non-destructive {@code getBytes()},
   * then delegates to the mixed dispatcher — the {@code approval}
   * subresource path is answered by expectations, everything else falls
   * through to CRUD.
   */
  private static final class RecordingDispatcher extends Dispatcher {
    private final Dispatcher delegate;

    private RecordingDispatcher(Map<ServerRequest, Queue<ServerResponse>> expectations) {
      this.delegate = new KubernetesMixedDispatcher(expectations);
    }

    @Override
    public MockResponse dispatch(RecordedRequest request) {
      byte[] body = request.getBody() == null ? new byte[0] : request.getBody().getBytes();
      if (body.length > 0) {
        REQUEST_BODIES.put(
            request.getMethod() + " " + request.getPath(),
            new String(body, StandardCharsets.UTF_8));
      }
      return delegate.dispatch(request);
    }

    @Override
    public void shutdown() {
      delegate.shutdown();
    }
  }

  @BeforeAll
  static void startCluster() {
    Map<ServerRequest, Queue<ServerResponse>> expectations = new LinkedHashMap<>();
    cluster =
        new KubernetesMockServer(
            new Context(),
            new MockWebServer(),
            expectations,
            new RecordingDispatcher(expectations),
            false);
    cluster.start();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      return sourceOf(Map.of(
          "ctx", cluster.url("/"),
          "ro", cluster.url("/")));
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient rest;

  private KubernetesClient adminClient;

  @BeforeEach
  void connectCluster() {
    adminClient = cluster.createClient();
    REQUEST_BODIES.clear();
    rest.postForEntity(
        url("/api/clusters/ctx/connect"), Map.of("protection", "OPEN"), String.class);
    rest.postForEntity(
        url("/api/clusters/ro/connect"), Map.of("protection", "READ_ONLY"), String.class);
  }

  // ---------------------------------------------------------------- helpers

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private static String approvalPath(String name) {
    return "/apis/certificates.k8s.io/v1/certificatesigningrequests/" + name + "/approval";
  }

  private void createCsr(String name, CertificateSigningRequestCondition... conditions) {
    var builder =
        new CertificateSigningRequestBuilder()
            .withNewMetadata()
            .withName(name)
            .endMetadata()
            .withNewSpec()
            .withRequest("Y2VydC1yZXF1ZXN0")
            .withSignerName("kubernetes.io/kube-apiserver-client")
            .endSpec();
    if (conditions.length > 0) {
      builder.withNewStatus().addToConditions(conditions).endStatus();
    }
    adminClient
        .certificates()
        .v1()
        .certificateSigningRequests()
        .resource(builder.build())
        .create();
    await(
        "csr " + name + " retrievable",
        TIMEOUT,
        () ->
            adminClient
                    .certificates()
                    .v1()
                    .certificateSigningRequests()
                    .withName(name)
                    .get()
                != null);
  }

  /**
   * The {@code approval} subresource is outside the CRUD dispatcher's path
   * grammar — answer PATCHes to it with a canned CSR carrying the decided
   * condition; the request bodies are asserted via {@link #REQUEST_BODIES}.
   */
  private static void expectApprovalPatch(String name, int code, Object body) {
    cluster.expect().patch().withPath(approvalPath(name)).andReturn(code, body).always();
  }

  private static CertificateSigningRequest decidedCsr(String name, String type) {
    return new CertificateSigningRequestBuilder()
        .withNewMetadata()
        .withName(name)
        .endMetadata()
        .withNewStatus()
        .addToConditions(
            new CertificateSigningRequestConditionBuilder()
                .withType(type)
                .withStatus("True")
                .build())
        .endStatus()
        .build();
  }

  private ResponseEntity<JsonNode> post(String ctx, String name, String verb, Object body) {
    return rest.postForEntity(
        url("/api/clusters/" + ctx + "/certificates/" + name + "/" + verb),
        body,
        JsonNode.class);
  }

  private static JsonNode patchBody(String key) {
    String body = REQUEST_BODIES.get(key);
    assertThat(body).as("recorded request body for " + key).isNotNull();
    try {
      return JSON.readTree(body);
    } catch (Exception e) {
      throw new AssertionError("unparsable request body: " + body, e);
    }
  }

  // ------------------------------------------------------------------ tests

  /**
   * REQ-911 gate: approve merge-patches {@code status.conditions} through
   * the {@code approval} subresource with an {@code Approved/True}
   * condition carrying the request's reason and message.
   */
  @Test
  void approve_patches_approval_subresource() throws Exception {
    createCsr("csr-approve");
    expectApprovalPatch("csr-approve", 200, decidedCsr("csr-approve", "Approved"));

    ResponseEntity<JsonNode> response =
        post("ctx", "csr-approve", "approve",
            Map.of("reason", "AdminOK", "message", "approved by ops"));

    assertThat(response.getStatusCode())
        .as("approve 2xx (body: %s)", response.getBody())
        .isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    String key = "PATCH " + approvalPath("csr-approve");
    await("approval PATCH recorded", TIMEOUT, () -> REQUEST_BODIES.containsKey(key));
    JsonNode conditions = patchBody(key).at("/status/conditions");
    assertThat(conditions.isArray()).isTrue();
    assertThat(conditions).hasSize(1);
    JsonNode condition = conditions.get(0);
    assertThat(condition.get("type").asString()).isEqualTo("Approved");
    assertThat(condition.get("status").asString()).isEqualTo("True");
    assertThat(condition.get("reason").asString()).isEqualTo("AdminOK");
    assertThat(condition.get("message").asString()).isEqualTo("approved by ops");
    assertThat(condition.get("lastUpdateTime").asString()).isNotBlank();
  }

  /** Deny issues the same approval-subresource PATCH with a Denied condition. */
  @Test
  void deny_patches_approval_subresource() throws Exception {
    createCsr("csr-deny");
    expectApprovalPatch("csr-deny", 200, decidedCsr("csr-deny", "Denied"));

    ResponseEntity<JsonNode> response = post("ctx", "csr-deny", "deny", Map.of());

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody().get("success").asBoolean()).isTrue();

    String key = "PATCH " + approvalPath("csr-deny");
    await("approval PATCH recorded", TIMEOUT, () -> REQUEST_BODIES.containsKey(key));
    JsonNode condition = patchBody(key).at("/status/conditions").get(0);
    assertThat(condition.get("type").asString()).isEqualTo("Denied");
    assertThat(condition.get("status").asString()).isEqualTo("True");
  }

  /**
   * Merge patch replaces arrays wholesale — existing conditions must be
   * carried through in the PATCH alongside the new decision.
   */
  @Test
  void approve_appends_to_existing_conditions() throws Exception {
    createCsr(
        "csr-append",
        new CertificateSigningRequestConditionBuilder()
            .withType("CertificateFailed")
            .withStatus("True")
            .withReason("SignerUnavailable")
            .build());
    expectApprovalPatch("csr-append", 200, decidedCsr("csr-append", "Approved"));

    ResponseEntity<JsonNode> response =
        post("ctx", "csr-append", "approve", Map.of("reason", "AdminOK"));

    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);

    String key = "PATCH " + approvalPath("csr-append");
    await("approval PATCH recorded", TIMEOUT, () -> REQUEST_BODIES.containsKey(key));
    JsonNode conditions = patchBody(key).at("/status/conditions");
    assertThat(conditions).hasSize(2);
    assertThat(conditions.get(0).get("type").asString()).isEqualTo("CertificateFailed");
    assertThat(conditions.get(1).get("type").asString()).isEqualTo("Approved");
  }

  /** A CSR already carrying an Approved or Denied condition answers 409 — no PATCH is issued. */
  @Test
  void already_approved_is_conflict() {
    createCsr(
        "csr-decided",
        new CertificateSigningRequestConditionBuilder()
            .withType("Approved")
            .withStatus("True")
            .build());

    ResponseEntity<JsonNode> approved = post("ctx", "csr-decided", "approve", Map.of());
    assertThat(approved.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(approved.getBody().get("error").asString()).isNotBlank();

    ResponseEntity<JsonNode> denied = post("ctx", "csr-decided", "deny", Map.of());
    assertThat(denied.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

    String key = "PATCH " + approvalPath("csr-decided");
    assertThat(REQUEST_BODIES.get(key))
        .as("a conflicted CSR must not be patched")
        .isNull();
  }

  @Test
  void unknown_csr_is_not_found() {
    ResponseEntity<JsonNode> response = post("ctx", "ghost-csr", "approve", Map.of());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody().get("error").asString()).isNotBlank();
  }

  @Test
  void unknown_context_is_not_found() {
    ResponseEntity<JsonNode> response = post("ghost", "csr-approve", "approve", Map.of());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  /** The POST is auto-gated by MutationPolicyInterceptor — read-only → 403. */
  @Test
  void approve_post_is_policy_gated() {
    ResponseEntity<JsonNode> response = post("ro", "csr-approve", "approve", Map.of());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(response.getBody().get("error").asString()).isEqualTo("mutation_denied");
  }

  /** An upstream RBAC denial on the approval PATCH is mirrored verbatim. */
  @Test
  void upstream_403_is_mirrored() {
    createCsr("csr-rbac");
    expectApprovalPatch(
        "csr-rbac",
        403,
        new StatusBuilder()
            .withStatus("Failure")
            .withReason("Forbidden")
            .withMessage("cannot update approval: RBAC denied by test")
            .withCode(403)
            .build());

    ResponseEntity<JsonNode> response = post("ctx", "csr-rbac", "approve", Map.of());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(response.getBody().get("error").asString())
        .contains("RBAC denied by test");
  }

  /** A non-4xx upstream failure on the approval PATCH becomes 502. */
  @Test
  void upstream_5xx_is_bad_gateway() {
    createCsr("csr-500");
    expectApprovalPatch(
        "csr-500",
        500,
        new StatusBuilder()
            .withStatus("Failure")
            .withReason("InternalError")
            .withMessage("etcd exploded")
            .withCode(500)
            .build());

    ResponseEntity<JsonNode> response = post("ctx", "csr-500", "approve", Map.of());
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_GATEWAY);
    assertThat(response.getBody().get("error").asString()).isNotBlank();
  }
}
