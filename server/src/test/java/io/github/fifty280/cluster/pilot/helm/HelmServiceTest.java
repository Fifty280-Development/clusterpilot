package io.github.fifty280.cluster.pilot.helm;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.fifty280.cluster.pilot.helm.dto.HelmReleaseResource;
import io.github.fifty280.cluster.pilot.resource.KindRegistry;
import java.util.List;
import org.junit.jupiter.api.Test;

class HelmServiceTest {

  private final HelmService service = new HelmService(null, new KindRegistry());

  @Test
  void parseManifestResources_extracts_all_documents() {
    String yaml =
        """
        ---
        apiVersion: apps/v1
        kind: Deployment
        metadata:
          name: my-app
          namespace: prod
        spec:
          replicas: 2
        ---
        apiVersion: v1
        kind: Service
        metadata:
          name: my-service
        ---
        # An empty document
        ---
        apiVersion: v1
        kind: ConfigMap
        metadata:
          name: my-config
          namespace: custom
        """;

    List<HelmReleaseResource> resources = service.parseManifestResources(yaml, "default");

    assertThat(resources).hasSize(3);

    HelmReleaseResource deploy = resources.get(0);
    assertThat(deploy.kind()).isEqualTo("Deployment");
    assertThat(deploy.pluralKind()).isEqualTo("deployments");
    assertThat(deploy.name()).isEqualTo("my-app");
    assertThat(deploy.namespace()).isEqualTo("prod");
    assertThat(deploy.apiVersion()).isEqualTo("apps/v1");

    HelmReleaseResource svc = resources.get(1);
    assertThat(svc.kind()).isEqualTo("Service");
    assertThat(svc.pluralKind()).isEqualTo("services");
    assertThat(svc.name()).isEqualTo("my-service");
    assertThat(svc.namespace()).isEqualTo("default"); // fell back to release namespace

    HelmReleaseResource cm = resources.get(2);
    assertThat(cm.kind()).isEqualTo("ConfigMap");
    assertThat(cm.pluralKind()).isEqualTo("configmaps");
    assertThat(cm.name()).isEqualTo("my-config");
    assertThat(cm.namespace()).isEqualTo("custom");
  }

  @Test
  void parseManifestResources_handles_empty_or_null() {
    assertThat(service.parseManifestResources(null, "default")).isEmpty();
    assertThat(service.parseManifestResources("", "default")).isEmpty();
    assertThat(service.parseManifestResources("   ", "default")).isEmpty();
    assertThat(service.parseManifestResources("---\n# comment only\n---", "default")).isEmpty();
  }
}
