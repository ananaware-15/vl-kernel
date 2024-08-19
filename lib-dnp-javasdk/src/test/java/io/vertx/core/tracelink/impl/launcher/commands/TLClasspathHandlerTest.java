package io.vertx.core.tracelink.impl.launcher.commands;

import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.tracelink.spi.launcher.TLExecutionContext;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(JUnit4.class)
public class TLClasspathHandlerTest {

    @Mock
    private Vertx vertx;

    @Mock
    private Handler<AsyncResult<String>> completionHandler;

    @Mock
    private TLExecutionContext context;

    private TLClasspathHandler classpathHandler;

    @Before
    public void setUp() {
        MockitoAnnotations.initMocks(this);
        classpathHandler = new TLBareCommand();
        ((TLBareCommand) classpathHandler).setExecutionContext(context);
    }

    @Test
    public void testDeploy_success() {
        // Given
        String verticle = "com.example.MyVerticle";
        DeploymentOptions options = new DeploymentOptions();

        // When
        classpathHandler.deploy(verticle, vertx, options, completionHandler);

        // Then
        verify(vertx).deployVerticle(eq(verticle), eq(options), any(Handler.class));
    }

    @Test
    public void testDeploy_withDefaultVerticleFactory() {
        // Given
        String prefix = "com.example";
        String verticle = "MyVerticle";
        DeploymentOptions options = new DeploymentOptions();

        // When
        when(context.get(eq("Default-Verticle-Factory"))).thenReturn(prefix);
        classpathHandler.deploy(verticle, vertx, options, completionHandler);

        // Then
        verify(vertx).deployVerticle(eq(prefix + ":" + verticle), eq(options), any(Handler.class));
    }
}
