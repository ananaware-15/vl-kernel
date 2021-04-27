package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.TLLoaderManager;
import com.tracelink.dnp.kernel.configs.DeploymentConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.reflect.Whitebox;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class VerticleDeployerTest {

    private static final String ARTIFACT_BUCKET = "test-artifact-bucket";
    private static final String JS_ARTIFACT_BUCKET = "jsArtifactBucket";

    @Mock
    private Vertx vertx;

    @Mock
    private DeploymentConfig deploymentConfig;

    @Mock
    private TLLoaderManager loaderManager;

    @Mock
    private ModuleContext moduleContext;

    private VerticleDeployer deployer;

    @Before
    public void beforeEach() {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        moduleContext = PowerMockito.mock(ModuleContext.class);

        deployer = new VerticleDeployer(vertx, ARTIFACT_BUCKET, deploymentConfig, loaderManager, logger);
    }

    @Test
    public void testGetS3BucketJava() {
        String overrideBucket = "my-bucket";
        Map<String, Object> config = Map.of(JS_ARTIFACT_BUCKET, overrideBucket);
        PowerMockito.when(moduleContext.getConfigMap()).thenReturn(config);
        PowerMockito.when(moduleContext.getModuleType()).thenReturn(ModuleType.JAVA);

        Try<String> getS3BucketWb =
                Try.of(() -> Whitebox.invokeMethod(deployer, "getS3Bucket", moduleContext));

        assertThat(getS3BucketWb.isSuccess(), is(true));
        assertThat(getS3BucketWb.get(), is(ARTIFACT_BUCKET));
    }

    @Test
    public void testGetS3BucketJsDefault() {
        PowerMockito.when(moduleContext.getModuleType()).thenReturn(ModuleType.JAVASCRIPT);

        Try<String> getS3BucketWb =
                Try.of(() -> Whitebox.invokeMethod(deployer, "getS3Bucket", moduleContext));

        assertThat(getS3BucketWb.isSuccess(), is(true));
        assertThat(getS3BucketWb.get(), is(ARTIFACT_BUCKET));
    }

    @Test
    public void testGetS3BucketJsOverride() {
        String overrideBucket = "my-bucket";
        Map<String, Object> config = Map.of(JS_ARTIFACT_BUCKET, overrideBucket);
        PowerMockito.when(moduleContext.getConfigMap()).thenReturn(config);
        PowerMockito.when(moduleContext.getModuleType()).thenReturn(ModuleType.JAVASCRIPT);

        Try<String> getS3BucketWb =
                Try.of(() -> Whitebox.invokeMethod(deployer, "getS3Bucket", moduleContext));

        assertThat(getS3BucketWb.isSuccess(), is(true));
        assertThat(getS3BucketWb.get(), is(overrideBucket));
    }
}
