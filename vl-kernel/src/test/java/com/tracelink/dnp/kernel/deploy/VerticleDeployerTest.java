package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.MessageRegistries;
import com.tracelink.dnp.kernel.TLLoaderManager;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.testutils.MockUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Single;
import io.vertx.core.DeploymentOptions;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.any;

public class VerticleDeployerTest {

    private ContextLogger logger;
    private DeploymentData deploymentData;
    private Supplier<TLMessageHandlerRegistry> messageHandlerRegistrySupplier;
    private VerticleDeployer deployer;

    @Before
    public void beforeEach() {
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        deploymentData = new DeploymentData()
                .withDeploymentId(uuid())
                .withDeploymentOptions(new DeploymentOptions())
                .withExpandedPath(Path.of(""))
                .withModuleContext(genModuleContext());

        Vertx vertx = Mockito.mock(Vertx.class);
        DeploymentConfig deploymentConfig = new DeploymentConfig()
                .withDeploymentName(getClass().getSimpleName())
                .withDeploymentTag(uuid());

        TLLoaderManager loaderManager = new TLLoaderManager();

        TLMessageHandlerRegistry registry = Mockito.mock(TLMessageHandlerRegistry.class);
        messageHandlerRegistrySupplier = MockUtils.spyLambda(() -> registry);
        deployer = new VerticleDeployer(vertx, deploymentConfig, logger, loaderManager, deploymentData,
                messageHandlerRegistrySupplier);
    }

    @Test
    public void testGetTlMessageHandlerRegistry() throws Exception {
        MessageRegistries.init();
        ExecutorService EXEC = Executors.newFixedThreadPool(4);
        List<Callable<TLMessageHandlerRegistry>> callables = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Callable<TLMessageHandlerRegistry> callable =
                    () -> deployer.getTlMessageHandlerRegistry(MessageRegistries.get().getRight(), logger);
            callables.add(callable);
        }

        List<Future<TLMessageHandlerRegistry>> futures = EXEC.invokeAll(callables);
        for (Future<TLMessageHandlerRegistry> future : futures) {
            future.get();
        }
        Mockito.verify(messageHandlerRegistrySupplier).get();
    }

    @Test
    public void testInvokeDeploy_Success() {
        VerticleDeployer spyDeployer = Mockito.spy(deployer);
        Mockito.doReturn(Single.just(deploymentData))
                .when(spyDeployer).vertxDeployVerticle(any(DeploymentData.class));

        spyDeployer.invokeDeploy(deploymentData)
                .test()
                .assertNoErrors()
                .assertValue(pair -> pair.getLeft().equals(deploymentData) && pair.getRight() != null);
    }

    @Test
    public void testInvokeDeploy_Error() {
        VerticleDeployer spyDeployer = Mockito.spy(deployer);
        Throwable deployError = new RuntimeException("Deploy error");
        Mockito.doReturn(Single.error(deployError))
                .when(spyDeployer).vertxDeployVerticle(any(DeploymentData.class));

        spyDeployer.invokeDeploy(deploymentData)
                .test()
                .assertError(deployError);
    }

    private ModuleContext genModuleContext() {
        return ModuleContext.builder()
                .withAppName("qe")
                .withModuleName(getClass().getSimpleName())
                .withManifestId(uuid())
                .build();
    }
}
