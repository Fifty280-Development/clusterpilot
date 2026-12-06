package io.github.fifty280.cluster.pilot.action;

import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.kubeconfigYaml;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.startMockServer;
import static org.assertj.core.api.Assertions.assertThat;
import static io.github.fifty280.cluster.pilot.cluster.TestClusterSupport.shutdownQuietly;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ContextInfo;
import io.github.fifty280.cluster.pilot.cluster.CredentialSource;
import io.github.fifty280.cluster.pilot.cluster.model.ClusterConnection;
import io.github.fifty280.cluster.pilot.cluster.model.ConnectRequest;
import io.github.fifty280.cluster.pilot.cluster.model.ProtectionState;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REQ-011.1/REQ-011.2 — server-side mutation policy enforcement.
 *
 * <p>A {@link org.springframework.web.servlet.HandlerInterceptor} guards every
 * mutating HTTP method (POST/PUT/PATCH/DELETE) under {@code /api/clusters/**}
 * except the connection-lifecycle endpoints. A stub mutating endpoint
 * ({@code POST|DELETE /api/clusters/{context}/mutate}) stands in for the real
 * action endpoints (IMPL-actions-endpoints) — denial must mean it never runs.
 *
 * <p>REQ-011.1: READ_ONLY → 403 policy error; PROTECTED-and-locked → 403;
 * OPEN → forwarded to the handler. REQ-011.2: {@code POST
 * /api/clusters/{ctx}/unlock} issues a time-boxed grant (header
 * {@code X-Unlock-Grant}); mutations pass until expiry or {@code POST
 * .../relock}; the grant is bound to its connection.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class MutationPolicyIT {

  private static final String GRANT_HEADER = "X-Unlock-Grant";

  private static KubernetesMockServer cluster;

  @BeforeAll
  static void startCluster() {
    cluster = startMockServer();
  }

  @AfterAll
  static void stopCluster() {
    shutdownQuietly(cluster);
  }

  /** Test clock — lets the expiry test advance time deterministically. */
  static final class MutableClock extends Clock {
    private final AtomicReference<Instant> now =
        new AtomicReference<>(Instant.parse("2026-11-14T00:00:00Z"));

    @Override
    public Instant instant() {
      return now.get();
    }

    @Override
    public ZoneId getZone() {
      return ZoneId.of("UTC");
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    void advance(Duration duration) {
      now.updateAndGet(i -> i.plus(duration));
    }
  }

  /** Stub mutating endpoint standing in for the future action endpoints. */
  @RestController
  static class StubMutatingController {
    final AtomicInteger invocations = new AtomicInteger();

    @PostMapping("/api/clusters/{context}/mutate")
    Map<String, Object> mutatePost(@PathVariable String context) {
      invocations.incrementAndGet();
      return Map.of("mutated", context);
    }

    @DeleteMapping("/api/clusters/{context}/mutate")
    Map<String, Object> mutateDelete(@PathVariable String context) {
      invocations.incrementAndGet();
      return Map.of("mutated", context);
    }

    @PutMapping("/api/clusters/{context}/mutate")
    Map<String, Object> mutatePut(@PathVariable String context) {
      invocations.incrementAndGet();
      return Map.of("mutated", context);
    }

    @PatchMapping("/api/clusters/{context}/mutate")
    Map<String, Object> mutatePatch(@PathVariable String context) {
      invocations.incrementAndGet();
      return Map.of("mutated", context);
    }

    /**
     * Same guarded surface, but the path variable is named {@code ctx} — the
     * name the actions endpoints (IMPL-actions-endpoints) will declare. The
     * interceptor must resolve the connection from the request path, not the
     * template-variable name (FIX-review-mutation-policy C1).
     */
    @PostMapping("/api/clusters/{ctx}/mutate2")
    Map<String, Object> mutate2(@PathVariable("ctx") String ctx) {
      invocations.incrementAndGet();
      return Map.of("mutated", ctx);
    }
  }

  @TestConfiguration
  static class TestBeans {

    @Bean
    @Primary
    CredentialSource stubCredentialSource() {
      List<String> contexts = List.of("ro", "open", "locked", "locked2");
      return new CredentialSource() {
        @Override
        public List<ContextInfo> contexts() {
          return contexts.stream()
              .map(c -> new ContextInfo(c, cluster.url("/"), c.equals("ro")))
              .toList();
        }

        @Override
        public Optional<byte[]> kubeconfig(String contextName) {
          return contexts.contains(contextName)
              ? Optional.of(
                  kubeconfigYaml(contextName, cluster.url("/"))
                      .getBytes(StandardCharsets.UTF_8))
              : Optional.empty();
        }
      };
    }

    @Bean
    @Primary
    MutableClock mutableClock() {
      return new MutableClock();
    }

    @Bean
    StubMutatingController stubMutatingController() {
      return new StubMutatingController();
    }
  }

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;
  @Autowired ClusterConnectionManager connections;
  @Autowired UnlockGrantService grantService;
  @Autowired MutableClock clock;
  @Autowired StubMutatingController stub;

  @BeforeEach
  void connectAll() {
    connections.connect(new ConnectRequest("ro", ProtectionState.READ_ONLY));
    connections.connect(new ConnectRequest("open", ProtectionState.OPEN));
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    connections.connect(new ConnectRequest("locked2", ProtectionState.PROTECTED));
    stub.invocations.set(0);
  }

  @AfterEach
  void disconnectAll() {
    for (String ctx : List.of("ro", "open", "locked", "locked2")) {
      try {
        connections.disconnect(ctx);
      } catch (ClusterConnectionManager.UnknownConnectionException ignored) {
        // already gone
      }
    }
  }

  private String url(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private ResponseEntity<Map<String, Object>> mutate(String context, String grant) {
    HttpHeaders headers = new HttpHeaders();
    if (grant != null) {
      headers.set(GRANT_HEADER, grant);
    }
    return restTemplate.exchange(
        url("/api/clusters/" + context + "/mutate"),
        HttpMethod.POST,
        new HttpEntity<>(headers),
        new ParameterizedTypeReference<>() {});
  }

  private String unlock(String context) {
    ResponseEntity<Map<String, Object>> response =
        restTemplate.exchange(
            url("/api/clusters/" + context + "/unlock"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody()).containsEntry("context", context);
    String grant = (String) response.getBody().get("grant");
    assertThat(grant).isNotBlank();
    assertThat(response.getBody().get("expiresAt")).isNotNull();
    return grant;
  }

  private ResponseEntity<Void> relock(String context) {
    return restTemplate.exchange(
        url("/api/clusters/" + context + "/relock"),
        HttpMethod.POST,
        null,
        Void.class);
  }

  // ------------------------------------------------------------- REQ-011.1

  @Test
  void mutation_on_readonly_denied() {
    ResponseEntity<Map<String, Object>> post = mutate("ro", null);
    assertThat(post.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(post.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", "read_only")
        .containsEntry("context", "ro")
        .containsEntry("protection", "READ_ONLY");

    // DELETE is guarded too — mutating methods, not just POST.
    ResponseEntity<Map<String, Object>> delete =
        restTemplate.exchange(
            url("/api/clusters/ro/mutate"),
            HttpMethod.DELETE,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(delete.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

    // Even a (forged) grant header cannot unlock a read-only connection.
    assertThat(mutate("ro", "any-token").getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    assertThat(stub.invocations.get()).isZero();
  }

  @Test
  void mutation_on_locked_protected_denied() {
    ResponseEntity<Map<String, Object>> response = mutate("locked", null);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(response.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", "locked")
        .containsEntry("context", "locked")
        .containsEntry("protection", "PROTECTED");

    // A bogus grant does not help.
    assertThat(mutate("locked", "bogus-grant").getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    assertThat(stub.invocations.get()).isZero();
  }

  @Test
  void mutation_on_open_forwarded() {
    ResponseEntity<Map<String, Object>> response = mutate("open", null);
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(response.getBody()).containsEntry("mutated", "open");
    assertThat(stub.invocations.get()).isEqualTo(1);
  }

  // ------------------------------------------- FIX-review-mutation-policy

  @Test
  void mutation_denied_when_path_variable_is_named_ctx() {
    // C1 — the actions API declares {ctx}; a guard keyed on the literal
    // variable name "context" would forward these requests unguarded.
    ResponseEntity<Map<String, Object>> locked =
        restTemplate.exchange(
            url("/api/clusters/locked/mutate2"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(locked.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(locked.getBody())
        .containsEntry("error", "mutation_denied")
        .containsEntry("code", "locked")
        .containsEntry("context", "locked")
        .containsEntry("protection", "PROTECTED");

    assertThat(
            restTemplate
                .exchange(
                    url("/api/clusters/ro/mutate2"),
                    HttpMethod.POST,
                    null,
                    new ParameterizedTypeReference<>() {})
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    // And the stub really is reachable when policy permits (i.e. the 403s
    // above are policy denials, not 404s).
    ResponseEntity<Map<String, Object>> permitted =
        restTemplate.exchange(
            url("/api/clusters/open/mutate2"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(permitted.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(permitted.getBody()).containsEntry("mutated", "open");
  }

  @ParameterizedTest
  @ValueSource(strings = {"PUT", "PATCH"})
  void put_and_patch_are_guarded_mutations(String method) {
    // M3 — MUTATING_METHODS covers PUT/PATCH; pin it against real mappings.
    assertThat(
            restTemplate
                .exchange(
                    url("/api/clusters/locked/mutate"),
                    HttpMethod.valueOf(method),
                    null,
                    new ParameterizedTypeReference<>() {})
                .getStatusCode())
        .isEqualTo(HttpStatus.FORBIDDEN);

    ResponseEntity<Map<String, Object>> permitted =
        restTemplate.exchange(
            url("/api/clusters/open/mutate"),
            HttpMethod.valueOf(method),
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(permitted.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(permitted.getBody()).containsEntry("mutated", "open");
  }

  @Test
  void bare_reconnect_preserves_declared_protection() {
    // I1 — an idempotent re-connect that omits the protection flag must not
    // silently reset the session to OPEN.
    ClusterConnection reconnected = connections.connect(new ConnectRequest("ro", null));
    assertThat(reconnected.protection()).isEqualTo(ProtectionState.READ_ONLY);
    assertThat(mutate("ro", null).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

    // An explicit flag still updates the protection in place.
    connections.connect(new ConnectRequest("ro", ProtectionState.OPEN));
    assertThat(mutate("ro", null).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  @Test
  void disconnect_orphans_and_evicts_the_grant() {
    String grant = unlock("locked");
    assertThat(grantService.outstandingGrants()).isEqualTo(1);

    // M1 — explicit disconnect orphans the grant and evicts the dead
    // session key; the map must not retain closed sessions.
    connections.disconnect("locked");
    assertThat(grantService.outstandingGrants()).isZero();

    // A replacement session must not accept the orphaned token.
    connections.connect(new ConnectRequest("locked", ProtectionState.PROTECTED));
    assertThat(mutate("locked", grant).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
  }

  // ------------------------------------------------------------- REQ-011.2

  @Test
  void unlock_grant_permits_then_expiry_denies() {
    assertThat(mutate("locked", null).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

    String grant = unlock("locked");
    ResponseEntity<Map<String, Object>> permitted = mutate("locked", grant);
    assertThat(permitted.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(permitted.getBody()).containsEntry("mutated", "locked");

    // Default TTL is 5m — push the clock past it and the same grant dies.
    clock.advance(Duration.ofMinutes(6));
    assertThat(mutate("locked", grant).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
  }

  @Test
  void relock_revokes_grant() {
    // Relock with nothing outstanding is a permitted no-op (lifecycle path,
    // not a guarded mutation).
    assertThat(relock("locked").getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

    String grant = unlock("locked");
    assertThat(mutate("locked", grant).getStatusCode()).isEqualTo(HttpStatus.OK);

    assertThat(relock("locked").getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    assertThat(mutate("locked", grant).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
  }

  @Test
  void grant_rejected_on_other_connection() {
    String grant = unlock("locked");

    // Same grant presented to a different protected connection → denied.
    assertThat(mutate("locked2", grant).getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

    // Sanity: it still works on the connection it was issued for.
    assertThat(mutate("locked", grant).getStatusCode()).isEqualTo(HttpStatus.OK);
  }

  @Test
  void unlock_on_readonly_denied_and_on_open_conflicts() {
    ResponseEntity<Map<String, Object>> readOnly =
        restTemplate.exchange(
            url("/api/clusters/ro/unlock"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(readOnly.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    assertThat(readOnly.getBody())
        .containsEntry("error", "unlock_denied")
        .containsEntry("code", "read_only")
        .containsEntry("protection", "READ_ONLY");

    ResponseEntity<Map<String, Object>> open =
        restTemplate.exchange(
            url("/api/clusters/open/unlock"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(open.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(open.getBody()).containsEntry("code", "not_protected");
  }

  @Test
  void unlock_on_unknown_connection_not_found() {
    // M2 — the 404 body uses the PolicyError JSON shape like every other
    // policy API error, not bare plain text.
    ResponseEntity<Map<String, Object>> response =
        restTemplate.exchange(
            url("/api/clusters/ghost/unlock"),
            HttpMethod.POST,
            null,
            new ParameterizedTypeReference<>() {});
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(response.getBody())
        .containsEntry("error", "unknown_connection")
        .containsEntry("code", "unknown_connection")
        .containsEntry("context", "ghost");
  }
}
