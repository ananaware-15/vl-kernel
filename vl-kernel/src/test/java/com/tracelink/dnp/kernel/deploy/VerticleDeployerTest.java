package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.MessageRegistries;
import com.tracelink.dnp.kernel.TLLoaderManager;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.APP_NAME;
import static com.tracelink.dnp.sdk.logging.ContextKeys.MODULE_NAME;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.verifyNew;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({VerticleDeployer.class, TLMessageHandlerRegistry.class})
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
    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = UnitTestUtils.createUnitTestLogger(getClass());
        s3Client = PowerMockito.mock(S3AsyncClient.class);
        moduleContext = mock(ModuleContext.class);
        when(moduleContext.getAppName()).thenReturn("qe");

        deployer = new VerticleDeployer(vertx, ARTIFACT_BUCKET, deploymentConfig, logger,
                loaderManager, Schedulers.trampoline(), s3Client, moduleContext);
    }

    @Test
    public void testGetTlMessageHandlerRegistry() throws Exception {
        TLMessageHandlerRegistry registry = mock(TLMessageHandlerRegistry.class);
        PowerMockito.whenNew(TLMessageHandlerRegistry.class).withAnyArguments().thenReturn(registry);
        MessageRegistries.init();
        ExecutorService EXEC = Executors.newFixedThreadPool(4);
        List<Callable<TLMessageHandlerRegistry>> callables = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Callable<TLMessageHandlerRegistry> callable = new Callable<TLMessageHandlerRegistry>() {
                @Override
                public TLMessageHandlerRegistry call() throws Exception {
                    return deployer.getTlMessageHandlerRegistry(MessageRegistries.get().getRight(), logger);
                }
            };
            callables.add(callable);
        }

        List<Future<TLMessageHandlerRegistry>> futures = EXEC.invokeAll(callables);
        for (Future<TLMessageHandlerRegistry> future : futures) {
            future.get();
        }
        verifyNew(TLMessageHandlerRegistry.class).withNoArguments();
    }
}
