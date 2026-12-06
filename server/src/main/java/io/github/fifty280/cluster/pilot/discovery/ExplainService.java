package io.github.fifty280.cluster.pilot.discovery;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.discovery.dto.ExplainNode;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.github.fifty280.cluster.pilot.resource.KindRegistry.KindDef;
import io.github.fifty280.cluster.pilot.resource.ResourceService.UnknownKindException;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.http.HttpRequest;
import io.fabric8.kubernetes.client.http.HttpResponse;
import io.github.fifty280.cluster.pilot.json.KubeJson;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;

/**
 * REQ-912 — the {@code kubectl explain} read: resolves the kind's schema in
 * the cluster's published OpenAPI v2 document ({@code GET /openapi/v2}) and
 * projects it into an {@link ExplainNode} tree — name, kubectl-style display
 * type, description and nested {@code fields}, following {@code $ref}s and
 * array {@code items}.
 *
 * <p>Kind resolution mirrors the other resource verbs: {@link KindRegistry}
 * (plural, singular or API kind name — including discovered CRD kinds whose
 * group/version come from the def's {@code ResourceDefinitionContext}) and,
 * as a kubectl-compatible fallback for kinds outside the registry, a
 * name-match on the definition's {@code x-kubernetes-group-version-kind}
 * extension or the definition key's last segment. A kind nothing matches is a
 * 404 ({@link UnknownKindException}), as is a {@code path} segment absent
 * from the tree ({@link UnknownPathException}). Session lookups go through
 * {@link ClusterConnectionManager#session} — an unmanaged context is a 404
 * before the cluster is touched.
 *
 * <p>The projection is recursive but bounded: a {@code $ref} already on the
 * ancestor chain yields a fieldless node rather than unbounded recursion
 * (self-referencing types like {@code JSONSchemaProps}).
 */
@Service
public class ExplainService {

  /** Upper bound on the blocking {@code /openapi/v2} fetch. */
  private static final Duration OPENAPI_TIMEOUT = Duration.ofSeconds(15);

  /** The openapi extension kubectl uses to bind a definition to a GVK. */
  private static final String GVK_EXTENSION = "x-kubernetes-group-version-kind";

  private final ClusterConnectionManager connections;
  private final KindRegistry registry;

  public ExplainService(ClusterConnectionManager connections, KindRegistry registry) {
    this.connections = connections;
    this.registry = registry;
  }

  /** A {@code ?path} segment that does not exist in the kind's schema tree — 404. */
  public static class UnknownPathException extends RuntimeException {
    public UnknownPathException(String path, String segment) {
      super("unknown field '" + segment + "' in path '" + path + "'");
    }
  }

  /**
   * The schema documentation tree for {@code kind} on {@code ctx}'s cluster,
   * drilled to {@code path} (dot-separated field names) when given.
   *
   * @throws UnknownConnectionException no managed connection for {@code ctx}
   * @throws UnknownKindException the kind is neither registered nor present
   *     in the cluster's OpenAPI definitions
   * @throws UnknownPathException a {@code path} segment matched no field
   * @throws KubernetesClientException the {@code /openapi/v2} fetch failed —
   *     the controller mirrors a 4xx status, anything else becomes 502
   */
  public ExplainNode explain(String ctx, String kind, String path) {
    ClusterSession session =
        connections
            .session(ctx)
            .orElseThrow(() -> new UnknownConnectionException(ctx));
    Optional<KindDef> def = registry.resolve(kind);
    JsonNode definitions = openApiV2(session.client()).path("definitions");
    String key =
        findDefinition(definitions, def.orElse(null), kind)
            .orElseThrow(() -> new UnknownKindException(kind));
    String name =
        def.map(KindDef::kindName).orElse(key.substring(key.lastIndexOf('.') + 1));
    return drill(toTree(name, definitions.path(key), definitions, Set.of()), path);
  }

  // ---- upstream fetch --------------------------------------------------------

  /**
   * GET {@code /openapi/v2} through the session client's HTTP stack (auth,
   * TLS and proxy config included — the same stack {@code
   * ClusterSession.probe} uses for {@code /version}). A non-200 upstream
   * status is rethrown as a {@link KubernetesClientException} carrying the
   * real code so the controller's 4xx-mirror/502 rule applies unchanged.
   */
  private JsonNode openApiV2(KubernetesClient client) {
    String url = client.getConfiguration().getMasterUrl() + "openapi/v2";
    HttpRequest request =
        client.getHttpClient().newHttpRequestBuilder().uri(url).build();
    HttpResponse<String> response;
    try {
      response =
          client
              .getHttpClient()
              .sendAsync(request, String.class)
              .get(OPENAPI_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new KubernetesClientException("interrupted fetching " + url, e);
    } catch (ExecutionException | TimeoutException e) {
      throw new KubernetesClientException("failed fetching " + url, e);
    }
    if (response.code() != 200) {
      throw new KubernetesClientException(
          "GET " + url + " returned HTTP " + response.code(), response.code(), null);
    }
    try {
      return KubeJson.MAPPER.readTree(response.body());
    } catch (JacksonException e) {
      throw new KubernetesClientException("invalid OpenAPI document from " + url, e);
    }
  }

  // ---- definition lookup -------------------------------------------------------

  /**
   * The definitions key for a kind. With a registry def, the GVK extension
   * is matched exactly ({@code group} may be absent or {@code ""} for core
   * types) — the same lookup kubectl performs. Without one (or when no
   * extension match exists, e.g. a doc that omits the extension), the
   * fallback is a case-insensitive match on the kind name: a GVK entry's
   * {@code kind} or the definition key's last segment.
   */
  private static Optional<String> findDefinition(
      JsonNode definitions, KindDef def, String requested) {
    if (def != null) {
      String group =
          def.rdc() != null ? def.rdc().getGroup() : HasMetadata.getGroup(def.type());
      String version =
          def.rdc() != null ? def.rdc().getVersion() : HasMetadata.getVersion(def.type());
      for (Map.Entry<String, JsonNode> entry : definitions.properties()) {
        if (hasGvk(entry.getValue(), group, version, def.kindName())) {
          return Optional.of(entry.getKey());
        }
      }
    }
    Optional<String> byName =
        findByName(definitions, def != null ? def.kindName() : requested);
    if (byName.isEmpty() && def != null) {
      byName = findByName(definitions, requested);
    }
    return byName;
  }

  private static boolean hasGvk(
      JsonNode schema, String group, String version, String kind) {
    for (JsonNode gvk : schema.path(GVK_EXTENSION)) {
      if (kind.equals(gvk.path("kind").asString())
          && version.equals(gvk.path("version").asString())
          && nullToEmpty(group).equals(gvk.path("group").asString(""))) {
        return true;
      }
    }
    return false;
  }

  private static Optional<String> findByName(JsonNode definitions, String name) {
    if (name == null) {
      return Optional.empty();
    }
    for (Map.Entry<String, JsonNode> entry : definitions.properties()) {
      String key = entry.getKey();
      if (key.substring(key.lastIndexOf('.') + 1).equalsIgnoreCase(name)) {
        return Optional.of(key);
      }
      for (JsonNode gvk : entry.getValue().path(GVK_EXTENSION)) {
        if (name.equalsIgnoreCase(gvk.path("kind").asString())) {
          return Optional.of(key);
        }
      }
    }
    return Optional.empty();
  }

  private static String nullToEmpty(String s) {
    return s == null ? "" : s;
  }

  // ---- projection -------------------------------------------------------------

  /**
   * Builds the {@link ExplainNode} for one schema node: follows a top-level
   * {@code $ref} (for object fields) or an array's {@code items.$ref} (for
   * object lists) to the definition holding the nested properties, then
   * recurses. {@code visited} carries the ancestor-chain ref names so a
   * self-referencing schema terminates in a fieldless node.
   */
  static ExplainNode toTree(
      String name, JsonNode schema, JsonNode definitions, Set<String> visited) {
    String description = text(schema.path("description"));
    String type = displayType(schema);

    String refName = refName(schema.path("$ref"));
    JsonNode items = schema.path("items");
    String itemsRef = items.isObject() ? refName(items.path("$ref")) : null;

    // The schema whose `properties` become this node's fields: a resolved
    // $ref target (object/array-item fields) or this schema itself.
    JsonNode fieldsOf = schema;
    Set<String> next = visited;
    String deref = refName != null ? refName : itemsRef;
    if (deref != null) {
      if (visited.contains(deref)) {
        fieldsOf = null; // recursive type — stop descending
      } else {
        JsonNode target = definitions.path(deref);
        fieldsOf = target.isObject() ? target : null;
        if (fieldsOf != null) {
          if (description == null && refName != null) {
            description = text(target.path("description"));
          }
          next = new HashSet<>(visited);
          next.add(deref);
        }
      }
    }

    List<ExplainNode> fields = List.of();
    if (fieldsOf != null) {
      JsonNode props = fieldsOf.path("properties");
      if (props.isObject()) {
        List<ExplainNode> children = new ArrayList<>();
        Set<String> childVisited = next;
        props.properties()
            .forEach(
                e -> children.add(toTree(e.getKey(), e.getValue(), definitions, childVisited)));
        fields = List.copyOf(children);
      }
    }
    return new ExplainNode(name, type, description, fields);
  }

  /** kubectl's display spelling for a schema node. */
  private static String displayType(JsonNode schema) {
    if (schema.path("x-kubernetes-int-or-string").asBoolean(false)) {
      return "IntOrString";
    }
    if (schema.path("$ref").isString()) {
      return "Object";
    }
    String type = schema.path("type").asString(null);
    if (type == null) {
      return "Object"; // free-form (x-kubernetes-preserve-unknown-fields & co.)
    }
    return switch (type) {
      case "array" -> {
        JsonNode items = schema.path("items");
        if (items.path("$ref").isString()) {
          yield "[]Object";
        }
        String itemType = items.path("type").asString(null);
        yield "[]" + (itemType != null ? itemType : "Object");
      }
      case "object" -> {
        JsonNode additional = schema.path("additionalProperties");
        if (additional.isObject()) {
          if (additional.path("$ref").isString()) {
            yield "map[string]Object";
          }
          String valueType = additional.path("type").asString(null);
          yield "map[string]" + (valueType != null ? valueType : "Object");
        }
        yield "Object";
      }
      default -> type;
    };
  }

  /** The {@code <name>} half of a {@code "#/definitions/<name>"} ref. */
  private static String refName(JsonNode ref) {
    if (!ref.isString()) {
      return null;
    }
    String value = ref.asString();
    return value.substring(value.lastIndexOf('/') + 1);
  }

  private static String text(JsonNode node) {
    return node.isString() ? node.asString() : null;
  }

  // ---- path drilling ------------------------------------------------------------

  /**
   * Walks {@code path} — dot-separated field names — from {@code root};
   * blank/absent paths return the root itself. An unmatched segment (a field
   * that does not exist, or a segment under a leaf like a scalar or map) is
   * an {@link UnknownPathException}.
   */
  static ExplainNode drill(ExplainNode root, String path) {
    if (path == null || path.isBlank()) {
      return root;
    }
    ExplainNode node = root;
    for (String segment : path.split("\\.")) {
      ExplainNode next = null;
      if (!segment.isEmpty()) {
        for (ExplainNode field : node.fields()) {
          if (field.name().equals(segment)) {
            next = field;
            break;
          }
        }
      }
      if (next == null) {
        throw new UnknownPathException(path, segment);
      }
      node = next;
    }
    return node;
  }
}
