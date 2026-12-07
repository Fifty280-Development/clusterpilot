package io.github.fifty280.cluster.pilot.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.fifty280.cluster.pilot.kubeconfig.saved.FileSavedKubeconfigStore;
import io.github.fifty280.cluster.pilot.kubeconfig.saved.SavedKubeconfigEntry;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * REQ-002.1 — a filesystem kubeconfig yields every context with its cluster
 * server and the current-context marker; a colon-separated {@code $KUBECONFIG}
 * list merges the same way kubectl merges it (first file wins on name clashes,
 * first file's current-context is authoritative).
 *
 * <p>REQ-305.2 — a saved-kubeconfigs dir ({@code ~/.clusterpilot/kubeconfigs/},
 * written by {@link FileSavedKubeconfigStore}) merges after the ambient files:
 * its entries' contexts list under the same first-wins name-clash rule, each
 * attributed to its manifest entry via {@link ContextInfo#savedEntry}, and
 * {@code kubeconfig(name)} serves the saved copies' bytes.
 */
class FileSystemCredentialSourceIT {

  private static final Path FIXTURE =
      Path.of("src/test/resources/kubeconfig/test-kubeconfig.yaml");
  private static final Path EXTRA =
      Path.of("src/test/resources/kubeconfig/extra-kubeconfig.yaml");

  /** Saved kubeconfig declaring two contexts (one flagged current-context). */
  private static final byte[] SAVED_KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: prod-cluster
        cluster:
          server: https://prod.example.com:6443
      contexts:
      - name: prod
        context:
          cluster: prod-cluster
          user: prod-user
      - name: staging
        context:
          cluster: prod-cluster
          user: prod-user
      current-context: prod
      users:
      - name: prod-user
        user:
          token: prod-token
      """
          .getBytes(StandardCharsets.UTF_8);

  /** Saved copy that clashes with the ambient fixture's {@code alpha} context. */
  private static final byte[] CLASHING_KUBECONFIG =
      """
      apiVersion: v1
      kind: Config
      clusters:
      - name: shadow-cluster
        cluster:
          server: https://shadow.example.com:6443
      contexts:
      - name: alpha
        context:
          cluster: shadow-cluster
          user: shadow-user
      - name: only-saved
        context:
          cluster: shadow-cluster
          user: shadow-user
      users:
      - name: shadow-user
        user:
          token: shadow-token
      """
          .getBytes(StandardCharsets.UTF_8);

  private final FileSystemCredentialSource source =
      new FileSystemCredentialSource(List.of(FIXTURE));

  @Test
  void listsAllContextsWithServersAndCurrentMarker() {
    List<ContextInfo> contexts = source.contexts();

    assertThat(contexts)
        .containsExactly(
            new ContextInfo("alpha", "https://alpha.example.com:6443", false),
            new ContextInfo("beta", "https://beta.example.com:6443", true),
            new ContextInfo("gamma", "https://gamma.example.com:6443", false));
  }

  @Test
  void returnsKubeconfigBytesForNamedContext() {
    Optional<byte[]> alpha = source.kubeconfig("alpha");
    assertThat(alpha).isPresent();
    assertThat(new String(alpha.get())).contains("alpha-cluster");

    assertThat(source.kubeconfig("no-such-context")).isEmpty();
  }

  @Test
  void missingFilesYieldNoContexts() {
    FileSystemCredentialSource empty =
        new FileSystemCredentialSource(List.of(Path.of("/nonexistent/kubeconfig")));

    assertThat(empty.contexts()).isEmpty();
    assertThat(empty.kubeconfig("anything")).isEmpty();
  }

  @Test
  void pathSpecMergesColonSeparatedFilesLikeKubectl() {
    FileSystemCredentialSource merged =
        FileSystemCredentialSource.fromPathSpec(FIXTURE + java.io.File.pathSeparator + EXTRA);

    assertThat(merged.contexts())
        .containsExactly(
            new ContextInfo("alpha", "https://alpha.example.com:6443", false),
            new ContextInfo("beta", "https://beta.example.com:6443", true),
            new ContextInfo("gamma", "https://gamma.example.com:6443", false),
            new ContextInfo("delta", "https://delta.example.com:6443", false));

    // current-context comes from the FIRST file in the list (kubectl semantics).
    assertThat(merged.contexts().stream().filter(ContextInfo::currentContext))
        .containsExactly(new ContextInfo("beta", "https://beta.example.com:6443", true));

    assertThat(merged.kubeconfig("delta")).isPresent();
  }

  @Test
  void tildeInPathSpecExpandsToUserHome(@TempDir Path home) throws IOException {
    Files.copy(FIXTURE, home.resolve("config"));
    String previous = System.setProperty("user.home", home.toString());
    try {
      FileSystemCredentialSource tilde =
          FileSystemCredentialSource.fromPathSpec("~/config");

      assertThat(tilde.contexts())
          .extracting(ContextInfo::name)
          .containsExactlyInAnyOrder("alpha", "beta", "gamma");
    } finally {
      System.setProperty("user.home", previous);
    }
  }

  @Test
  void savedEntryContextsMergeAfterAmbientAttributedToTheEntry(@TempDir Path dir) {
    saveEntry(dir, "prod", SAVED_KUBECONFIG);

    FileSystemCredentialSource merged =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);

    assertThat(merged.contexts())
        .containsExactly(
            new ContextInfo("alpha", "https://alpha.example.com:6443", false),
            new ContextInfo("beta", "https://beta.example.com:6443", true),
            new ContextInfo("gamma", "https://gamma.example.com:6443", false),
            // The saved copy's own current-context marker ("prod") does not
            // leak into the listing — `current` names the ambient selection.
            new ContextInfo("prod", "https://prod.example.com:6443", false, "prod"),
            new ContextInfo("staging", "https://prod.example.com:6443", false, "prod"));
  }

  @Test
  void ambientContextWinsNameClashWithSavedCopy(@TempDir Path dir) {
    saveEntry(dir, "shadow", CLASHING_KUBECONFIG);

    FileSystemCredentialSource merged =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);

    assertThat(merged.contexts())
        .containsExactly(
            new ContextInfo("alpha", "https://alpha.example.com:6443", false),
            new ContextInfo("beta", "https://beta.example.com:6443", true),
            new ContextInfo("gamma", "https://gamma.example.com:6443", false),
            new ContextInfo("only-saved", "https://shadow.example.com:6443", false, "shadow"));

    // First-wins applies to the served bytes too: `alpha` is the ambient
    // file's copy, not the saved one.
    assertThat(new String(merged.kubeconfig("alpha").orElseThrow()))
        .contains("alpha-cluster");
    assertThat(new String(merged.kubeconfig("only-saved").orElseThrow()))
        .contains("shadow-cluster");
  }

  @Test
  void kubeconfigServesSavedCopyBytes(@TempDir Path dir) {
    saveEntry(dir, "prod", SAVED_KUBECONFIG);

    FileSystemCredentialSource merged =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);

    assertThat(merged.kubeconfig("prod")).contains(SAVED_KUBECONFIG);
    assertThat(merged.kubeconfig("staging")).contains(SAVED_KUBECONFIG);
    assertThat(merged.kubeconfig("no-such-context")).isEmpty();
  }

  @Test
  void multipleSavedEntriesEachAttributeTheirOwnContexts(@TempDir Path dir)
      throws IOException {
    saveEntry(dir, "prod", SAVED_KUBECONFIG);
    saveEntry(dir, "extra", Files.readAllBytes(EXTRA));

    FileSystemCredentialSource merged =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);

    assertThat(merged.contexts())
        .containsExactly(
            new ContextInfo("alpha", "https://alpha.example.com:6443", false),
            new ContextInfo("beta", "https://beta.example.com:6443", true),
            new ContextInfo("gamma", "https://gamma.example.com:6443", false),
            new ContextInfo("prod", "https://prod.example.com:6443", false, "prod"),
            new ContextInfo("staging", "https://prod.example.com:6443", false, "prod"),
            new ContextInfo("delta", "https://delta.example.com:6443", false, "extra"));
  }

  @Test
  void corruptSavedCopyIsSkippedWithoutBreakingListing(@TempDir Path dir)
      throws IOException {
    saveEntry(dir, "broken", SAVED_KUBECONFIG);
    // Corrupt the managed copy after the save — the manifest entry stays.
    Files.writeString(dir.resolve("broken.kubeconfig"), "this is not a kubeconfig");

    FileSystemCredentialSource merged =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);

    assertThat(merged.contexts())
        .containsExactly(
            new ContextInfo("alpha", "https://alpha.example.com:6443", false),
            new ContextInfo("beta", "https://beta.example.com:6443", true),
            new ContextInfo("gamma", "https://gamma.example.com:6443", false));
    assertThat(merged.kubeconfig("prod")).isEmpty();
  }

  @Test
  void missingManifestAndUnparseableManifestReadAsNoSavedEntries(@TempDir Path dir)
      throws IOException {
    // Missing manifest: the dir simply has no entries.
    FileSystemCredentialSource absent =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);
    assertThat(absent.contexts()).hasSize(3);

    // Garbage manifest: warn + treated as empty, never a listing failure.
    Files.writeString(dir.resolve("manifest.json"), "{ this is not json");
    FileSystemCredentialSource garbage =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);
    assertThat(garbage.contexts()).hasSize(3);

    // Nonexistent saved dir behaves the same as an empty one.
    FileSystemCredentialSource noDir =
        new FileSystemCredentialSource(List.of(FIXTURE), dir.resolve("nope"));
    assertThat(noDir.contexts()).hasSize(3);
  }

  @Test
  void entryWhoseCopyFileVanishedContributesNothing(@TempDir Path dir) throws IOException {
    saveEntry(dir, "ghost", SAVED_KUBECONFIG);
    Files.delete(dir.resolve("ghost.kubeconfig"));

    FileSystemCredentialSource merged =
        new FileSystemCredentialSource(List.of(FIXTURE), dir);

    assertThat(merged.contexts())
        .extracting(ContextInfo::name)
        .containsExactly("alpha", "beta", "gamma");
    assertThat(merged.kubeconfig("prod")).isEmpty();
  }

  private static void saveEntry(Path dir, String name, byte[] kubeconfig) {
    new FileSavedKubeconfigStore(dir)
        .save(
            ConnectionOwnerResolver.LOCAL,
            new SavedKubeconfigEntry(name, name + "-upload.yaml", Instant.now(), null),
            kubeconfig);
  }
}
