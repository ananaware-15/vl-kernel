package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.MessageRegistries;
import com.tracelink.dnp.kernel.TLLoaderManager;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Single;
import io.vertx.core.DeploymentOptions;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.*;
import static org.mockito.Mockito.never;


@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({VerticleDeployer.class, TLMessageHandlerRegistry.class})
public class VerticleDeployerTest {

    @Mock
    private Vertx vertx;

    @Mock
    private DeploymentConfig deploymentConfig;

    @Mock
    private TLLoaderManager loaderManager;

    @Mock
    private ModuleContext moduleContext;

    @Mock
    private ContextLogger logger;

    private VerticleDeployer deployer;

    @Mock
    private DeploymentData mockDeploymentData;
    //private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = UnitTestUtils.createUnitTestLogger(getClass());

        DeploymentData deploymentData = new DeploymentData()
                .withModuleContext(genModuleContext());

        when(moduleContext.getManifestId()).thenReturn("manifest-id");
        when(moduleContext.getModuleName()).thenReturn("module-name");
        when(mockDeploymentData.getArtifactName()).thenReturn("artifact-name");

        deployer = new VerticleDeployer(vertx, deploymentConfig, logger, loaderManager, deploymentData);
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
                public TLMessageHandlerRegistry call() {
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

    private ModuleContext genModuleContext() {
        return ModuleContext.builder()
                .withAppName("qe")
                .withModuleName(getClass().getSimpleName())
                .withManifestId(uuid())
                .build();
    }

    @Test
    public void testInvokeDeploy_Success() throws Exception {
        DeploymentData deploymentData = new DeploymentData().withModuleContext(genModuleContext());
        ContextLogger mockLogger = Mockito.mock(ContextLogger.class);
        VerticleDeployer spyDeployer = PowerMockito.spy(deployer);

        Whitebox.setInternalState(spyDeployer, "logger", mockLogger);

        DeploymentOptions mockDeploymentOptions = new DeploymentOptions();
        deploymentData.withDeploymentOptions(mockDeploymentOptions);
        PowerMockito.doReturn(deploymentData)
                .when(spyDeployer, "createDeploymentOptions", anyString(), any(DeploymentData.class));

        String mockDeploymentId = "mockDeploymentId";
        DeploymentData successfulDeploymentData = deploymentData.withDeploymentId(mockDeploymentId);
        PowerMockito.doReturn(Single.just(successfulDeploymentData))
                .when(spyDeployer, "vertxDeployVerticle", any(DeploymentData.class));

        Single<Pair<DeploymentData, String>> result = Whitebox.invokeMethod(spyDeployer, "invokeDeploy", successfulDeploymentData);

        result.test()
                .assertNoErrors()
                .assertValue(pair -> pair.getLeft().equals(successfulDeploymentData) && pair.getRight() != null);

        // Verify the logger interactions
        verify(mockLogger).info(contains("Finished deploying"));
        verify(mockLogger, never()).error(anyString(), any(Throwable.class));
    }

    @Test
    public void testInvokeDeploy_Error() throws Exception {
        DeploymentData deploymentData = new DeploymentData().withModuleContext(genModuleContext());
        ContextLogger mockLogger = Mockito.mock(ContextLogger.class);
        VerticleDeployer spyDeployer = PowerMockito.spy(deployer);

        Whitebox.setInternalState(spyDeployer, "logger", mockLogger);

        DeploymentOptions mockDeploymentOptions = new DeploymentOptions();
        deploymentData.withDeploymentOptions(mockDeploymentOptions);
        PowerMockito.doReturn(deploymentData)
                .when(spyDeployer, "createDeploymentOptions", anyString(), any(DeploymentData.class));

        PowerMockito.doReturn(Single.error(new RuntimeException("Deploy error")))
                .when(spyDeployer, "vertxDeployVerticle", any(DeploymentData.class));

        Single<Pair<DeploymentData, String>> result = Whitebox.invokeMethod(spyDeployer, "invokeDeploy", deploymentData);

        result.test()
                .assertValue(pair -> pair.getLeft().equals(deploymentData) && pair.getRight() != null)
                .assertComplete();

        // Verify the logger interactions for error handling
        verify(mockLogger).error(contains("Error in deploying verticle"), any(RuntimeException.class));
    }


}
