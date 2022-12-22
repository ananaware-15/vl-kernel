package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.TLLoaderManager;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import software.amazon.awssdk.services.s3.S3AsyncClient;

public class VerticleDeployerTest {

    private static final String ARTIFACT_BUCKET = "test-artifact-bucket";

    @Mock
    private Vertx vertx;

    @Mock
    private DeploymentConfig deploymentConfig;

    @Mock
    private TLLoaderManager loaderManager;

    @Mock
    private S3AsyncClient s3Client;

    @Mock
    private ModuleContext moduleContext;

    private VerticleDeployer deployer;

    @Before
    public void beforeEach() {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        s3Client = PowerMockito.mock(S3AsyncClient.class);
        moduleContext = PowerMockito.mock(ModuleContext.class);

        deployer = new VerticleDeployer(vertx, ARTIFACT_BUCKET, deploymentConfig, logger,
                loaderManager, Schedulers.trampoline(), s3Client, moduleContext);
    }
}
