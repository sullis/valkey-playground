package io.github.sullis.valkey.playground;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.extension.AfterClassTemplateInvocationCallback;
import org.junit.jupiter.api.extension.BeforeClassTemplateInvocationCallback;
import org.junit.jupiter.api.extension.ClassTemplateInvocationContext;
import org.junit.jupiter.api.extension.ClassTemplateInvocationContextProvider;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.platform.commons.support.AnnotationSupport;
import org.testcontainers.utility.DockerImageName;

/**
 * JUnit Jupiter {@link ClassTemplateInvocationContextProvider} backing {@link ValkeyClusterTest}.
 * Produces one class-template invocation per requested Valkey version, starting a dedicated
 * {@link ValkeyCluster} before each invocation, closing it afterwards, and resolving
 * {@link ValkeyCluster} and {@link DockerImageName} parameters.
 */
final class ValkeyClusterExtension implements ClassTemplateInvocationContextProvider {
  @Override
  public boolean supportsClassTemplate(final ExtensionContext context) {
    return AnnotationSupport.isAnnotated(context.getRequiredTestClass(), ValkeyClusterTest.class);
  }

  @Override
  public Stream<ClassTemplateInvocationContext> provideClassTemplateInvocationContexts(
      final ExtensionContext context) {
    ValkeyClusterTest annotation =
        AnnotationSupport.findAnnotation(context.getRequiredTestClass(), ValkeyClusterTest.class)
            .orElseThrow();
    int shards = annotation.shards();
    List<DockerImageName> images = annotation.versions().length == 0
        ? List.of(ValkeyImage.DEFAULT_VALKEY_IMAGE)
        : Arrays.stream(annotation.versions()).map(ValkeyVersion::image).toList();
    return images.stream().map(image -> invocationContext(shards, image));
  }

  private static ClassTemplateInvocationContext invocationContext(
      final int shards, final DockerImageName image) {
    ValkeyCluster cluster = ValkeyCluster.withShards(shards).onImage(image);
    Extension invocationExtension = new ClusterInvocationExtension(cluster, image);
    return new ClassTemplateInvocationContext() {
      @Override
      public String getDisplayName(final int invocationIndex) {
        return image.asCanonicalNameString();
      }

      @Override
      public List<Extension> getAdditionalExtensions() {
        return List.of(invocationExtension);
      }
    };
  }

  private record ClusterInvocationExtension(ValkeyCluster cluster, DockerImageName image)
      implements BeforeClassTemplateInvocationCallback,
          AfterClassTemplateInvocationCallback,
          ParameterResolver {
    @Override
    public void beforeClassTemplateInvocation(final ExtensionContext context) throws Exception {
      cluster.beforeAll(context);
    }

    @Override
    public void afterClassTemplateInvocation(final ExtensionContext context) {
      cluster.afterAll(context);
    }

    @Override
    public boolean supportsParameter(
        final ParameterContext parameterContext, final ExtensionContext extensionContext) {
      Class<?> type = parameterContext.getParameter().getType();
      return type.equals(ValkeyCluster.class) || type.equals(DockerImageName.class);
    }

    @Override
    public Object resolveParameter(
        final ParameterContext parameterContext, final ExtensionContext extensionContext) {
      Class<?> type = parameterContext.getParameter().getType();
      if (type.equals(ValkeyCluster.class)) {
        return cluster;
      }
      return image;
    }
  }
}
