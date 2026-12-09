package io.github.fifty280.cluster.pilot.helm;

import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager;
import io.github.fifty280.cluster.pilot.cluster.ClusterConnectionManager.UnknownConnectionException;
import io.github.fifty280.cluster.pilot.cluster.ClusterSession;
import io.github.fifty280.cluster.pilot.helm.ReleaseDecoder.DecodedRelease;
import io.github.fifty280.cluster.pilot.helm.dto.HelmRelease;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseDetail;
import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseDetail.HelmRevision;
import io.fabric8.kubernetes.api.model.Secret;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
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

  public HelmService(ClusterConnectionManager connections) {
    this.connections = connections;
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
