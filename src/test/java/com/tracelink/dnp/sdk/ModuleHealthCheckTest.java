package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.health.check.HealthCheck;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.vertx.core.Promise;
import org.apache.commons.lang3.StringUtils;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class ModuleHealthCheckTest extends ContextTestHelper {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ModuleHealthCheckTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        System.setProperty("local", "true");
        System.setProperty("disableRouting", "true");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ModuleHealthCheckTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Test
    public void getCheckCommandSuccess() {
        HealthCheck.HealthCheckConfigs<?> healthCheckConfigs = new HealthCheck.HealthCheckConfigs<>()
                .withName(moduleContext.getModuleName())
                .withId(moduleContext.moduleHash())
                .withMillisecondsFrequency(1000L)
                .withModuleContext(moduleContext)
                .withVertx(coreVertx)
                .withLogger(contextLogger);

        var dnpContext = mock(TLContext.class);
        var applicationModuleHolder = mock(TLApplicationModuleHolder.class);
        when(applicationModuleHolder.onHealthCheck(dnpContext)).thenReturn(Completable.complete());

        var moduleHealthCheck = new ModuleHealthCheck(
                healthCheckConfigs,
                moduleContext,
                applicationModuleHolder,
                () -> Maybe.just(dnpContext)
        );

        Promise<Void> promiseResult = Promise.promise();
        moduleHealthCheck.getCheckCommand().handle(promiseResult);

        promiseResult.future().toCompletionStage().toCompletableFuture().join();
        verify(applicationModuleHolder, times(1)).onHealthCheck(dnpContext);
    }

    @Test
    public void getCheckCommandFailPermanently() {
        HealthCheck.HealthCheckConfigs<?> healthCheckConfigs = new HealthCheck.HealthCheckConfigs<>()
                .withName(moduleContext.getModuleName())
                .withId(moduleContext.moduleHash())
                .withMillisecondsFrequency(1000L)
                .withModuleContext(moduleContext)
                .withVertx(coreVertx)
                .withLogger(contextLogger);

        var dnpContext = mock(TLContext.class);
        var applicationModuleHolder = mock(TLApplicationModuleHolder.class);
        when(applicationModuleHolder.onHealthCheck(dnpContext)).thenReturn(Completable.complete());

        var moduleHealthCheck = new ModuleHealthCheck(
                healthCheckConfigs,
                moduleContext,
                applicationModuleHolder,
                () -> Maybe.just(dnpContext)
        );

        var originalError = new Exception("I failed");
        var permanentlyFailedMessage = "Oops no recovery danger ahead";
        moduleHealthCheck.setHealthCheckPermanently(permanentlyFailedMessage, originalError);

        Try.run(() -> checkHealth(moduleHealthCheck))
                .onFailure(e -> {
                    assertTrue(StringUtils.endsWithIgnoreCase(e.getMessage(), permanentlyFailedMessage));
                    assertNotNull(e.getCause());
                })
                .onSuccess(() -> {
                    assertFalse("Expect test to fail", true);
                });
        verify(applicationModuleHolder, times(0)).onHealthCheck(dnpContext);
    }

    /**
     * To call the health check
     */
    private void checkHealth(ModuleHealthCheck healthCheck) {
        Promise<Void> promiseResult = Promise.promise();
        Try.run(() -> healthCheck.getCheckCommand().handle(promiseResult)).onFailure(promiseResult::tryFail);
        promiseResult.future().toCompletionStage().toCompletableFuture().join();
    }
}
