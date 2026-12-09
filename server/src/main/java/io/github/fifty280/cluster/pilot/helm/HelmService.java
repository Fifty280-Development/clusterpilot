package io.github.fifty280.cluster.pilot.helm;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.helm.ReleaseDecoder.DecodedRelease;
import io.github.fifty280.cluster.pilot.helm.dto.HelmRelease;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseDetail;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseDetail.HelmRevision;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseResource;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.Secret;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.batch.v1.Job;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MappingIterator;
import tools.jackson.databind.node.ObjectNode;
import tools.jackson.dataformat.yaml.YAMLMapper;

/**
 * REQ-105.2 — helm release reads through the Kubernetes client only: every
 * {@code helm.sh/release.v1} storage secret (selected by {@code owner=helm})
 * is one release revision; {@link ReleaseDecoder} turns it into a record.
 * No helm binary is resolved anywhere on this path.
 *
 * <p>{@link #list} groups revisions per {@code (namespace, name)} and returns
 * the latest one — the same rows {@code helm list} would show, which means
 * releases whose latest revision is {@code status=deleted} (uninstalled, but
 * the storage secrets remain) are hidden. {@link #detail} returns the latest
 * revision's merged values (chart defaults + user-supplied overrides),
 * rendered manifest, and the full revision history sorted by revision —
 * including uninstalled releases, like {@code helm status}/{@code helm
 * history}.
 *
 * <p>Secrets are read with a direct filtered list, not an informer — helm
 * storage blobs can be large, and these endpoints are on-demand reads.
 * Secrets that fail to decode are skipped with a warning; they never break
 * the list.
 */
@Service
public class HelmService {

  private static final Logger log = LoggerFactory.getLogger(HelmService.class);

  /** The label helm stamps on every release-storage secret. */
  private static final String HELM_OWNER_LABEL = "owner";

  private static final String HELM_OWNER = "helm";

  /** Release-name label helm stamps alongside {@code owner} (with {@code version}). */
  private static final String HELM_NAME_LABEL = "name";

  /** Latest-revision status {@code helm list} hides by default. */
  private static final String DELETED_STATUS = "deleted";

  /** Storage-secret type written by helm v3. */
  private static final String RELEASE_SECRET_TYPE = "helm.sh/release.v1";

  private static final YAMLMapper YAML = new YAMLMapper();

  private final ClusterConnectionManager connections;
  private final KindRegistry kinds;

  public HelmService(ClusterConnectionManager connections) {
    this(connections, new KindRegistry());
  }

  @Autowired
  public HelmService(ClusterConnectionManager connections, KindRegistry kinds) {
    this.connections = connections;
    this.kinds = kinds;
  }

  /**
   * Latest revision of every release on {@code context}, sorted by
   * (namespace, name).
   *
   * @throws UnknownConnectionException no managed connection for the context
   */
  public List<HelmRelease> list(String context) {
    return list(context, null);
  }

  /**
   * Latest revision of every release on {@code context} optionally narrowed
   * to {@code namespace}, sorted by (namespace, name).
   *
   * @throws UnknownConnectionException no managed connection for the context
   */
  public List<HelmRelease> list(String context, String namespace) {
    return byRelease(decodeAll(session(context), namespace)).values().stream()
        .map(revisions -> revisions.get(revisions.size() - 1))
        .filter(r -> !DELETED_STATUS.equals(r.status())) // helm list parity
        .map(HelmService::toRelease)
        .toList();
  }

  /**
   * Detail for one release: latest revision's merged values + rendered
   * manifest + ascending revision history.
   *
   * @throws UnknownConnectionException no managed connection for the context
   * @throws ReleaseNotFoundException no decodable revision of the release
   */
  public HelmReleaseDetail detail(String context, String namespace, String name) {
    List<DecodedRelease> revisions =
        byRelease(decodeForRelease(session(context), namespace, name))
            .get(key(namespace, name));
    if (revisions == null || revisions.isEmpty()) {
      throw new ReleaseNotFoundException(namespace, name);
    }
    DecodedRelease latest = revisions.get(revisions.size() - 1);
    return new HelmReleaseDetail(
        toRelease(latest),
        mergedValues(latest.chartValues(), latest.userValues()),
        latest.manifest(),
        revisions.stream()
            .map(r -> new HelmRevision(r.revision(), r.status(), iso(r.updated())))
            .toList());
  }

  /**
   * Constituent Kubernetes objects belonging to the Helm release, combining
   * declared manifest resources with live label-associated objects.
   */
  public List<HelmReleaseResource> resources(String context, String namespace, String name) {
    HelmReleaseDetail releaseDetail = detail(context, namespace, name);
    ClusterSession session = session(context);

    List<HelmReleaseResource> declared = parseManifestResources(releaseDetail.manifest(), namespace);
    Map<String, HelmReleaseResource> merged = new LinkedHashMap<>();
    for (HelmReleaseResource r : declared) {
      merged.put(resourceKey(r.kind(), r.namespace(), r.name()), r);
    }

    Set<String> searchKinds = Set.of(
        "deployments", "statefulsets", "daemonsets", "replicasets", "jobs", "cronjobs",
        "pods", "services", "ingresses", "configmaps", "secrets", "persistentvolumeclaims");

    for (String plural : searchKinds) {
      kinds.resolve(plural).ifPresent(kd -> {
        try {
          var client = session.client();
          List<? extends HasMetadata> items = kd.operation(client).inNamespace(namespace)
              .withLabel("app.kubernetes.io/instance", name).list().getItems();
          if (items.isEmpty()) {
            items = kd.operation(client).inNamespace(namespace)
                .withLabel("release", name).list().getItems();
          }
          for (HasMetadata obj : items) {
            String k = obj.getKind();
            String n = obj.getMetadata().getName();
            String ns = obj.getMetadata().getNamespace() != null ? obj.getMetadata().getNamespace() : namespace;
            String age = obj.getMetadata().getCreationTimestamp();
            String status = resolveStatus(obj);
            boolean ready = isReady(status);
            merged.put(resourceKey(k, ns, n), new HelmReleaseResource(
                k, kd.kind(), n, ns, obj.getApiVersion(), status, ready, age));
          }
        } catch (Exception e) {
          log.debug("error querying live resources for kind {} in release {}: {}", plural, name, e.getMessage());
        }
      });
    }

    for (Map.Entry<String, HelmReleaseResource> entry : merged.entrySet()) {
      HelmReleaseResource r = entry.getValue();
      if ("Declared".equals(r.status())) {
        kinds.resolve(r.kind()).ifPresent(kd -> {
          try {
            var op = kd.operation(session.client());
            HasMetadata live = kd.namespaced()
                ? (HasMetadata) op.inNamespace(r.namespace()).withName(r.name()).get()
                : (HasMetadata) op.withName(r.name()).get();
            if (live != null) {
              String age = live.getMetadata().getCreationTimestamp();
              String status = resolveStatus(live);
              boolean ready = isReady(status);
              entry.setValue(new HelmReleaseResource(r.kind(), kd.kind(), r.name(), r.namespace(), r.apiVersion(), status, ready, age));
            } else {
              entry.setValue(new HelmReleaseResource(r.kind(), r.pluralKind(), r.name(), r.namespace(), r.apiVersion(), "Missing", false, null));
            }
          } catch (Exception e) {
            entry.setValue(new HelmReleaseResource(r.kind(), r.pluralKind(), r.name(), r.namespace(), r.apiVersion(), "Missing", false, null));
          }
        });
      }
    }

    List<HelmReleaseResource> result = new ArrayList<>(merged.values());
    result.sort(Comparator.comparing(HelmReleaseResource::kind).thenComparing(HelmReleaseResource::name));
    return result;
  }

  /**
   * Parses multi-document release YAML into declared resource identifiers.
   */
  public List<HelmReleaseResource> parseManifestResources(String manifestYaml, String releaseNamespace) {
    if (manifestYaml == null || manifestYaml.isBlank()) {
      return List.of();
    }
    List<HelmReleaseResource> list = new ArrayList<>();
    try {
      MappingIterator<JsonNode> it = YAML.readerFor(JsonNode.class).readValues(manifestYaml);
      while (it.hasNext()) {
        JsonNode doc = it.next();
        if (doc == null || !doc.isObject() || doc.isEmpty()) {
          continue;
        }
        String kind = doc.path("kind").asString(null);
        String apiVersion = doc.path("apiVersion").asString(null);
        JsonNode metadata = doc.path("metadata");
        String name = metadata.path("name").asString(null);
        if (kind == null || kind.isBlank() || name == null || name.isBlank()) {
          continue;
        }
        String ns = metadata.path("namespace").asString(releaseNamespace);
        if (ns == null || ns.isBlank()) {
          ns = releaseNamespace;
        }
        String plural = pluralKind(kind);
        list.add(new HelmReleaseResource(kind, plural, name, ns, apiVersion, "Declared", true, null));
      }
    } catch (Exception e) {
      log.warn("Failed to parse helm manifest YAML documents: {}", e.getMessage());
    }
    return list;
  }

  private static String resourceKey(String kind, String namespace, String name) {
    return (kind != null ? kind.toLowerCase(Locale.ROOT) : "") + "/" + (namespace != null ? namespace : "") + "/" + name;
  }

  private String pluralKind(String kind) {
    if (kinds == null || kind == null) {
      return kind != null ? kind.toLowerCase(Locale.ROOT) + "s" : "";
    }
    return kinds.resolve(kind).map(KindRegistry.KindDef::kind).orElseGet(() -> kind.toLowerCase(Locale.ROOT) + "s");
  }

  private static String resolveStatus(HasMetadata obj) {
    if (obj instanceof Deployment d) {
      var s = d.getStatus();
      if (s != null) {
        int replicas = s.getReplicas() != null ? s.getReplicas() : 0;
        int ready = s.getReadyReplicas() != null ? s.getReadyReplicas() : 0;
        return ready + "/" + replicas + " Ready";
      }
      return "Active";
    }
    if (obj instanceof Pod p) {
      var s = p.getStatus();
      return s != null && s.getPhase() != null ? s.getPhase() : "Running";
    }
    if (obj instanceof Job j) {
      var s = j.getStatus();
      if (s != null && s.getSucceeded() != null && s.getSucceeded() > 0) {
        return "Completed";
      }
      if (s != null && s.getFailed() != null && s.getFailed() > 0) {
        return "Failed";
      }
      return "Running";
    }
    return "Active";
  }

  private static boolean isReady(String status) {
    if (status == null) return false;
    String s = status.toLowerCase(Locale.ROOT);
    return !s.contains("missing") && !s.contains("failed") && !s.contains("error") && !s.contains("0/");
  }

  // ---- secret collection --------------------------------------------------

  private ClusterSession session(String context) {
    return connections
        .session(context)
        .orElseThrow(() -> new UnknownConnectionException(context));
  }

  /**
   * All decodable release revisions on the session's cluster. The label
   * selector narrows the server-side fetch; the type check is belt-and-braces
   * in case the API server ignores selectors (and to exclude any
   * helm-owned-but-not-release secret).
   */
  private List<DecodedRelease> decodeAll(ClusterSession session) {
    return decodeAll(session, null);
  }

  private List<DecodedRelease> decodeAll(ClusterSession session, String namespace) {
    var op = session.client().secrets();
    var scoped = (namespace != null && !namespace.isBlank())
        ? op.inNamespace(namespace)
        : op.inAnyNamespace();
    return decode(
        scoped
            .withLabel(HELM_OWNER_LABEL, HELM_OWNER)
            .list()
            .getItems());
  }

  /**
   * Decoded revisions for one release. The fetch is narrowed server-side to
   * the release's namespace and the {@code name} label helm stamps on every
   * storage secret — {@link #detail} must not fetch+gunzip every release blob
   * on the cluster to render one. When nothing matches (e.g. a writer that
   * omits the label), it falls back to all helm-owned secrets in the
   * namespace; grouping still keys on the parsed name, so a wider fetch stays
   * correct.
   */
  private List<DecodedRelease> decodeForRelease(
      ClusterSession session, String namespace, String name) {
    List<Secret> secrets =
        session
            .client()
            .secrets()
            .inNamespace(namespace)
            .withLabel(HELM_NAME_LABEL, name)
            .withLabel(HELM_OWNER_LABEL, HELM_OWNER)
            .list()
            .getItems();
    if (secrets.isEmpty()) {
      secrets =
          session
              .client()
              .secrets()
              .inNamespace(namespace)
              .withLabel(HELM_OWNER_LABEL, HELM_OWNER)
              .list()
              .getItems();
    }
    return decode(secrets);
  }

  private List<DecodedRelease> decode(List<Secret> secrets) {
    List<DecodedRelease> decoded = new ArrayList<>();
    for (Secret secret : secrets) {
      if (!RELEASE_SECRET_TYPE.equals(secret.getType())) {
        continue;
      }
      ReleaseDecoder.decode(secret)
          .ifPresentOrElse(
              decoded::add,
              () ->
                  log.warn(
                      "skipping undecodable helm release secret {}",
                      nameOf(secret)));
    }
    return decoded;
  }

  /**
   * Revisions grouped by {@code namespace/name}, each list sorted ascending
   * by revision so the last element is the latest.
   */
  private static Map<String, List<DecodedRelease>> byRelease(List<DecodedRelease> all) {
    Map<String, List<DecodedRelease>> grouped = new TreeMap<>();
    for (DecodedRelease r : all) {
      grouped.computeIfAbsent(key(r.namespace(), r.name()), k -> new ArrayList<>()).add(r);
    }
    grouped.values().forEach(revs -> revs.sort(Comparator.comparingInt(DecodedRelease::revision)));
    return grouped;
  }

  private static String key(String namespace, String name) {
    return (namespace == null ? "" : namespace) + "/" + name;
  }

  private static String nameOf(Secret secret) {
    if (secret.getMetadata() == null) {
      return "<unknown>";
    }
    return secret.getMetadata().getNamespace() + "/" + secret.getMetadata().getName();
  }

  private static HelmRelease toRelease(DecodedRelease r) {
    return new HelmRelease(
        r.name(), r.namespace(), r.chart(), r.chartVersion(),
        r.revision(), r.status(), iso(r.updated()));
  }

  private static String iso(Instant instant) {
    return instant == null ? null : instant.toString();
  }

  // ---- values merge ---------------------------------------------------------

  /**
   * Effective values = chart defaults deep-merged with the user-supplied
   * overrides (override wins per key, maps merge recursively — the same
   * coalescing helm applies). Stored YAML that fails to parse falls back to
   * the raw user-supplied blob rather than failing the detail read.
   */
  private static String mergedValues(String chartDefaults, String userValues) {
    try {
      JsonNode merged = deepMerge(readYaml(chartDefaults), readYaml(userValues));
      if (merged == null || merged.isNull() || merged.isMissingNode()) {
        return "";
      }
      return YAML.writeValueAsString(merged);
    } catch (JacksonException e) {
      log.debug("stored helm values are not parseable YAML; returning user values verbatim", e);
      return userValues != null ? userValues : chartDefaults != null ? chartDefaults : "";
    }
  }

  private static JsonNode readYaml(String doc) {
    if (doc == null || doc.isBlank()) {
      return null;
    }
    return YAML.readTree(doc);
  }

  private static JsonNode deepMerge(JsonNode base, JsonNode override) {
    if (override == null) {
      return base;
    }
    if (base == null) {
      return override;
    }
    if (base.isObject() && override.isObject()) {
      ObjectNode merged = (ObjectNode) base.deepCopy();
      override
          .properties()
          .forEach(
              e -> {
                // Helm's CoalesceTables: an explicit null in the override
                // deletes the key (the "disable a default block" idiom) —
                // it does not render `key: null`.
                if (e.getValue().isNull()) {
                  merged.remove(e.getKey());
                } else {
                  merged.set(e.getKey(), deepMerge(merged.get(e.getKey()), e.getValue()));
                }
              });
      return merged;
    }
    return override;
  }

  /** No decodable revision exists for the requested release. */
  public static class ReleaseNotFoundException extends RuntimeException {
    public ReleaseNotFoundException(String namespace, String name) {
      super("no helm release " + name + " in namespace " + namespace);
    }
  }
}
