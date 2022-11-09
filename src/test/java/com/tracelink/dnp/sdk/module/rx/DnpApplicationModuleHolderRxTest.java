package com.tracelink.dnp.sdk.module.rx;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.featureflags.FeatureFlags;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import io.reactivex.Completable;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({FeatureFlags.class})
public class DnpApplicationModuleHolderRxTest extends JavaTestBase {


    @Before
    public void beforeEach()
            throws Exception {
        super.beforeEach();
    }

    @Test
    public void testOnStart() {
        DnpApplicationModuleHolderRx goodAppModule = new DnpApplicationModuleHolderRx(new GoodApplicationModuleRx());
        goodAppModule.onStart(dnpContext)
                .andThen(Completable
                        .fromAction(() -> dnpContext.log().info("Executed inside DnpApplicationModuleHolderRx")))
                .test()
                .assertNoErrors();

        DnpApplicationModuleHolderRx badAppModule = new DnpApplicationModuleHolderRx(new BadApplicationModuleRx());
        badAppModule.onStart(dnpContext)
                .andThen(Completable
                        .fromAction(() -> dnpContext.log().info("Executed inside DnpApplicationModuleHolderRx")))
                .test()
                .assertErrorMessage("Error while doing a thread sleep");
    }

    @Test
    public void testDoHealthCheckSucceeded() {
        DnpApplicationModuleHolderRx goodAppModule = new DnpApplicationModuleHolderRx(new GoodApplicationModuleRx());

        goodAppModule.onHealthCheck(dnpContext)
                .andThen(Completable
                        .fromAction(() -> dnpContext.log().info("Executed doHealthCheck DnpApplicationModuleHolderRx")))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testDoHealthCheckFailed() {
        DnpApplicationModuleHolderRx badAppModule = new DnpApplicationModuleHolderRx(new BadApplicationModuleRx());
        badAppModule.onHealthCheck(dnpContext)
                .andThen(Completable
                        .fromAction(() -> {
                            throw new Exception("Healthcheck should have failed");
                        }))
                .test()
                .assertErrorMessage("Healthcheck failed");
    }
}


class GoodApplicationModuleRx implements DnpApplicationModuleRx {
    @Override
    public Completable start(DnpContextRx context) {
        return Completable.fromAction(() -> {
            context.log().info("Executed Inside ApplicationModuleRX");
            Thread.sleep(1000);
        });
    }

    @Override
    public Completable healthCheck(DnpContextRx context) {
        return Completable.fromAction(() -> {
            context.log().info("Healthcheck successful inside ApplicationModuleRX");
        });
    }

    @Override
    public Completable finish(DnpContextRx context) {
        return Completable.complete();
    }
}

class BadApplicationModuleRx implements DnpApplicationModuleRx {
    @Override
    public Completable start(DnpContextRx context) {
        return Completable.fromAction(() -> {
            context.log().info("Executed Inside ApplicationModuleRX");
            Thread.sleep(1000);
            throw new BadRequestException("Error while doing a thread sleep");
        });
    }

    @Override
    public Completable healthCheck(DnpContextRx context) {
        return Completable.fromAction(() -> {
            context.log().info("Healthcheck failed inside ApplicationModuleRX");
            throw new Exception("Healthcheck failed");
        });
    }

    @Override
    public Completable finish(DnpContextRx context) {
        return Completable.complete();
    }
}
