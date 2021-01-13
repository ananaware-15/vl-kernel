package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import io.reactivex.Completable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpApplicationModuleHolderTest {
    @Mock
    protected DnpContext dnpContextNonRx;

    @Mock
    protected ContextLogger contextLogger;

    @Before
    public void beforeEach()
            throws Exception {
        when(dnpContextNonRx.log()).thenReturn(contextLogger);
    }

    @Test
    public void testDoHealthCheckSucceeded() {
        DnpApplicationModuleHolder goodAppModule = new DnpApplicationModuleHolder(new GoodApplicationModule());
        goodAppModule.doHealthCheck(dnpContextNonRx)
                .andThen(Completable
                        .fromAction(() -> dnpContextNonRx.log().info("Executed doHealthCheck DnpApplicationModuleHolder")))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testDoHealthCheckFailed() {
        DnpApplicationModuleHolder badAppModule = new DnpApplicationModuleHolder(new BadApplicationModule());
        badAppModule.doHealthCheck(dnpContextNonRx)
                .andThen(Completable
                        .fromAction(() -> {
                            throw new Exception("Healthcheck should have failed");
                        }))
                .test()
                .assertErrorMessage("Healthcheck failed inside ApplicationModule");
    }
}

class GoodApplicationModule implements DnpApplicationModule {

    @Override
    public void healthCheck(DnpContext context) {
        context.log().info("Healthcheck successful inside ApplicationModule");
    }

    @Override
    public void onStart(DnpContext context) {
        context.log().info("onStart successful inside ApplicationModule");
    }

    @Override
    public void onFinish(DnpContext context) {
        context.log().info("onFinish successful inside ApplicationModule");
    }
}

class BadApplicationModule implements DnpApplicationModule {

    @Override
    public void healthCheck(DnpContext context) {
        throw new RuntimeException("Healthcheck failed inside ApplicationModule");
    }

    @Override
    public void onStart(DnpContext context) {
        throw new RuntimeException("onStart failed inside ApplicationModule");
    }

    @Override
    public void onFinish(DnpContext context) {
        throw new RuntimeException("onFinish failed inside ApplicationModule");
    }
}