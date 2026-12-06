package io.github.fifty280.cluster.pilot.api;

import static org.assertj.core.api.Assertions.assertThat;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import io.github.fifty280.cluster.pilot.LocalRestClient;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

/**
 * REQ-305.3 — the local saved-kubeconfig REST surface (ConOps §3.4/D2):
 * {@code GET|POST|DELETE /api/kubeconfigs/saved[/{name}]} fronts
 * {@code FileSavedKubeconfigStore} with entry metadata only —
 * {@code {name, source, addedAt, contexts[]}}, the same shape the hosted
 * listing (REQ-306) serves so the {@code /start} client is uniform.
 *
 * <p>Fixture kubeconfigs embed marker strings ({@code MARKER-…}) in their
 * user tokens and server URLs so every response body can be scanned for
 * leaked credential material. The store dir is a throwaway temp directory —
 * never the developer's real {@code ~/.clusterpilot/kubeconfigs}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("local")
class SavedKubeconfigsIT {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static Path storeDir;

  @DynamicPropertySource
  static void storePath(DynamicPropertyRegistry registry) throws IOException {
    // Keep the file store out of the developer's real ~/.clusterpilot.
    storeDir = Files.createTempDirectory("saved-kubeconfigs-it");
    registry.add("clusterpilot.kubeconfigs-path", () -> storeDir.toString());
  }

  /**
   * A parseable kubeconfig whose context name, server URL and user token
   * embed the marker, so response bodies can be scanned for credential
   * material and context names matched exactly.
   */
  private static String kubeconfig(String contextName) {
    return """
        apiVersion: v1
        kind: Config
        clusters:
        - name: %s-cluster
          cluster:
            server: https://MARKER-%s.example.com:6443
            insecure-skip-tls-verify: true
        users:
        - name: %s-user
          user:
            token: MARKER-%s-secret-token
        contexts:
        - name: %s
          context:
            cluster: %s-cluster
            user: %s-user
        - name: %s-second
          context:
            cluster: %s-cluster
            user: %s-user
        current-context: %s
        """
        .formatted(
            contextName, contextName, contextName, contextName, contextName, contextName,
            contextName, contextName, contextName, contextName, contextName);
  }

  /** A well-formed kubeconfig document that declares no contexts. */
  private static final String NO_CONTEXT_KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: orphaned-cluster
        cluster:
          server: https://MARKER-noctx.example.com:6443
      users:
      - name: orphaned-user
        user:
          token: MARKER-noctx-secret-token
      contexts: []
      """;

  /**
   * A parseable kubeconfig whose only {@code contexts:} entry has no
   * {@code name:} — fabric8 yields {@code NamedContext{name=null}}, which is
   * not a usable context and must be rejected like a zero-context upload.
   */
  private static final String NAMELESS_CONTEXT_KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: nameless-cluster
        cluster:
          server: https://MARKER-nameless.example.com:6443
      users:
      - name: nameless-user
        user:
          token: MARKER-nameless-secret-token
      contexts:
      - context:
          cluster: nameless-cluster
          user: nameless-user
      """;

  @LocalServerPort int port;

  @Autowired LocalRestClient restTemplate;

  @BeforeEach
  void cleanStore() throws IOException {
    if (!Files.isDirectory(storeDir)) {
      return;
    }
    try (Stream<Path> files = Files.list(storeDir)) {
      for (Path file : files.toList()) {
        Files.deleteIfExists(file);
      }
    }
  }

  private String api(String path) {
    return "http://127.0.0.1:" + port + path;
  }

  private ResponseEntity<String> upload(String name, String kubeconfig) {
    HttpHeaders multipart = new HttpHeaders();
    multipart.setContentType(MediaType.MULTIPART_FORM_DATA);
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("name", name);
    body.add("file", resource(kubeconfig.getBytes(StandardCharsets.UTF_8)));
    return restTemplate.postForEntity(
        api("/api/kubeconfigs/saved"), new HttpEntity<>(body, multipart), String.class);
  }

  private ResponseEntity<String> listSaved() {
    return restTemplate.exchange(
        api("/api/kubeconfigs/saved"), HttpMethod.GET, null, String.class);
  }

  private ResponseEntity<String> deleteSaved(String name) {
    return restTemplate.exchange(
        api("/api/kubeconfigs/saved/" + name), HttpMethod.DELETE, null, String.class);
  }

  private static ByteArrayResource resource(byte[] bytes) {
    return new ByteArrayResource(bytes) {
      @Override
      public String getFilename() {
        return "kubeconfig.yaml";
      }
    };
  }

  private static Set<String> fieldNames(JsonNode entry) {
    Set<String> out = new LinkedHashSet<>();
    for (String key : entry.propertyNames()) {
      out.add(key);
    }
    return out;
  }

  private static Set<String> contextsOf(JsonNode entry) {
    Set<String> out = new LinkedHashSet<>();
    for (JsonNode context : entry.get("contexts")) {
      out.add(context.asString());
    }
    return out;
  }

  // ------------------------------------------------------------- REQ-305.3

  @Test
  void empty_store_lists_nothing() throws Exception {
    ResponseEntity<String> response = listSaved();
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(MAPPER.readTree(response.getBody())).isEmpty();
  }

  @Test
  void post_valid_upload_returns_201_and_metadata_only() throws Exception {
    ResponseEntity<String> created = upload("web", kubeconfig("web-ctx"));
    assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);

    JsonNode entry = MAPPER.readTree(created.getBody());
    assertThat(fieldNames(entry))
        .as("uniform /start entry shape — metadata only")
        .containsExactlyInAnyOrder("name", "source", "addedAt", "contexts");
    assertThat(entry.get("name").asString()).isEqualTo("web");
    assertThat(entry.get("source").asString()).isEqualTo("private");
    assertThat(entry.get("addedAt").asString()).isNotBlank();
    assertThat(contextsOf(entry))
        .containsExactlyInAnyOrder("web-ctx", "web-ctx-second");

    assertThat(created.getBody())
        .as("no kubeconfig bytes in the response")
        .doesNotContain("MARKER", "apiVersion", "kubeconfig.yaml");
  }

  @Test
  void get_lists_saved_entries_with_context_names_only() throws Exception {
    assertThat(upload("web", kubeconfig("web-ctx")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(upload("db", kubeconfig("db-ctx")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);

    ResponseEntity<String> response = listSaved();
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(response.getBody());
    assertThat(entries).hasSize(2);
    for (JsonNode entry : entries) {
      assertThat(fieldNames(entry))
          .containsExactlyInAnyOrder("name", "source", "addedAt", "contexts");
      assertThat(entry.get("source").asString()).isEqualTo("private");
    }
    JsonNode web = entries.get(0).get("name").asString().equals("web")
        ? entries.get(0)
        : entries.get(1);
    assertThat(contextsOf(web)).containsExactlyInAnyOrder("web-ctx", "web-ctx-second");

    assertThat(response.getBody())
        .as("list bodies carry no kubeconfig bytes, tokens, or server URLs")
        .doesNotContain("MARKER", "apiVersion", "example.com");
  }

  @Test
  void post_without_contexts_is_400_and_nothing_is_persisted() throws Exception {
    for (String content : new String[] {NO_CONTEXT_KUBECONFIG, "not a kubeconfig at all", ""}) {
      assertThat(upload("bad", content).getStatusCode())
          .as("content with zero contexts must be rejected")
          .isEqualTo(HttpStatus.BAD_REQUEST);
    }
    ResponseEntity<String> response = listSaved();
    assertThat(MAPPER.readTree(response.getBody()))
        .as("rejected uploads left nothing persisted")
        .isEmpty();
  }

  @Test
  void post_nameless_context_is_400_and_nothing_is_persisted() throws Exception {
    // A contexts: entry without name: is invalid input — it must be
    // rejected *before* the copy is persisted, and the listing must not be
    // left with an entry that NPEs every subsequent GET.
    assertThat(upload("bad", NAMELESS_CONTEXT_KUBECONFIG).getStatusCode())
        .as("a context with no name: is not a usable context — reject like a zero-context upload")
        .isEqualTo(HttpStatus.BAD_REQUEST);

    ResponseEntity<String> response = listSaved();
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    assertThat(MAPPER.readTree(response.getBody()))
        .as("rejected upload left nothing persisted")
        .isEmpty();
  }

  @Test
  void get_tolerates_a_saved_entry_whose_context_has_no_name() throws Exception {
    // Defense in depth: simulate a poisoned on-disk entry (written before
    // the validation tightened, or hand-edited) whose managed copy declares
    // a context without name:. The listing must keep answering 200 — the
    // nameless entry contributes no context names, not a 500.
    Files.write(
        storeDir.resolve("poisoned.kubeconfig"),
        NAMELESS_CONTEXT_KUBECONFIG.getBytes(StandardCharsets.UTF_8));
    Files.writeString(
        storeDir.resolve("manifest.json"),
        "{\"local\":[{\"name\":\"poisoned\",\"source\":\"upload:poisoned.yaml\","
            + "\"addedAt\":\"2026-11-16T00:00:00Z\",\"file\":\"poisoned.kubeconfig\"}]}");

    ResponseEntity<String> response = listSaved();
    assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    JsonNode entries = MAPPER.readTree(response.getBody());
    assertThat(entries).hasSize(1);
    assertThat(entries.get(0).get("name").asString()).isEqualTo("poisoned");
    assertThat(contextsOf(entries.get(0)))
        .as("a context with no name: contributes no names — never a null/NPE")
        .isEmpty();
  }

  @Test
  void error_bodies_never_echo_uploaded_content() throws Exception {
    // Force a 400 on a name violation while the file carries marker
    // material: the error must describe the name, never the content.
    ResponseEntity<String> badName = upload("bad/name", kubeconfig("leak-check"));
    assertThat(badName.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(badName.getBody())
        .doesNotContain("MARKER", "secret-token", "example.com", "apiVersion");

    ResponseEntity<String> noContexts = upload("bad2", NO_CONTEXT_KUBECONFIG);
    assertThat(noContexts.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    assertThat(noContexts.getBody())
        .doesNotContain("MARKER", "secret-token", "example.com", "apiVersion");
  }

  @Test
  void delete_removes_entry_and_list_omits_it() throws Exception {
    assertThat(upload("web", kubeconfig("web-ctx")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    assertThat(deleteSaved("web").getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

    JsonNode entries = MAPPER.readTree(listSaved().getBody());
    assertThat(entries).isEmpty();

    assertThat(deleteSaved("web").getStatusCode())
        .as("second delete is a miss")
        .isEqualTo(HttpStatus.NOT_FOUND);
    assertThat(deleteSaved("ghost").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
  }

  @Test
  void duplicate_name_is_409() throws Exception {
    assertThat(upload("web", kubeconfig("web-ctx")).getStatusCode())
        .isEqualTo(HttpStatus.CREATED);
    ResponseEntity<String> conflict = upload("web", kubeconfig("other-ctx"));
    assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    assertThat(conflict.getBody())
        .doesNotContain("MARKER", "secret-token", "apiVersion");

    // The original entry is untouched by the rejected save.
    JsonNode entries = MAPPER.readTree(listSaved().getBody());
    assertThat(entries).hasSize(1);
    assertThat(contextsOf(entries.get(0)))
        .containsExactlyInAnyOrder("web-ctx", "web-ctx-second");
  }
}
