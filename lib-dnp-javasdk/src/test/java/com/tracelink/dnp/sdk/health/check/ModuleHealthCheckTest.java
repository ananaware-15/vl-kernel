package com.tracelink.dnp.sdk.health.check;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleHealthCheckConfig;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Scheduler;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class ModuleHealthCheckTest {

    private ModuleContext moduleContext;
    private ContextLogger logger;
    private ModuleCircuitBreakerRegistry circuitBreakerRegistry;
    private TLToggleCircuitBreaker circuitBreaker;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ModuleHealthCheckTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ModuleHealthCheckTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        moduleContext = genModuleContext();
        logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        TLToggleCircuitBreaker breaker = PowerMockito.mock(TLToggleCircuitBreaker.class);
        circuitBreaker = PowerMockito.spy(breaker);
        circuitBreakerRegistry = PowerMockito.mock(ModuleCircuitBreakerRegistry.class);
        Mockito.when(circuitBreakerRegistry.getCustomCircuitBreaker(anyString(), any(), any(), anyBoolean())).thenReturn(circuitBreaker);
    }

    @Test
    public void testConstruct() {
        new ModuleHealthCheck(moduleContext, circuitBreakerRegistry, logger);
        Mockito.verify(circuitBreaker).onSuccess(anyLong(), any());
    }

    @Test
    public void testStart() {
        setupScheduler();

        AtomicInteger counter = startModuleHealthCheck(0).getRight();
        assertThat(counter.get(), is(1));
    }

    @Test
    public void testHealthCheckTimeout() {
        setupScheduler();

        AtomicInteger counter = startModuleHealthCheck(1000).getRight();
        assertThat(counter.get(), is(1));

        ArgumentCaptor<String> errMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> errThrow = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).error(errMsg.capture(), errThrow.capture());
        assertThat(errMsg.getValue(), containsString("Module health check failed"));
        assertThat(errThrow.getValue(), is(instanceOf(TimeoutException.class)));

        Mockito.verify(circuitBreaker).onError(anyLong(), any(), any());
    }

    @Test(timeout = 5000)
    public void testStop() {
        Pair<Scheduler.Worker, Disposable> setup = setupScheduler();
        Scheduler.Worker worker = setup.getLeft();
        Disposable schedulePeriodic = setup.getRight();

        Pair<ModuleHealthCheck, AtomicInteger> start = startModuleHealthCheck(0);
        assertThat(start.getRight().get(), is(1));

        ModuleHealthCheck moduleHealthCheck = start.getLeft();
        moduleHealthCheck.stop();

        assertTrue(worker.isDisposed());
        assertTrue(schedulePeriodic.isDisposed());
    }

    private ModuleContext genModuleContext() {
        Map<String, Object> configMap = Map.of(
                "moduleHealthcheck", new ModuleHealthCheckConfig().withTimeout(100));

        return ModuleContext.builder()
                .withAppName(getClass().getName())
                .withModuleName(getClass().getSimpleName())
                .withBuildName("1.2.3-4")
                .withConfigMap(configMap)
                .build();
    }

    private Pair<Scheduler.Worker, Disposable> setupScheduler() {
        AtomicBoolean periodicDisposed = new AtomicBoolean(false);
        Disposable schedulePeriodic = PowerMockito.mock(Disposable.class);
        PowerMockito.doAnswer(inv -> periodicDisposed.get()).when(schedulePeriodic).isDisposed();
        PowerMockito.doAnswer(inv -> periodicDisposed.getAndSet(true)).when(schedulePeriodic).dispose();

        AtomicBoolean workerDisposed = new AtomicBoolean(false);
        Scheduler.Worker worker = PowerMockito.mock(Scheduler.Worker.class);
        PowerMockito.doAnswer(inv -> workerDisposed.getAndSet(true)).when(worker).dispose();
        PowerMockito.doAnswer(inv -> workerDisposed.get()).when(worker).isDisposed();
        PowerMockito.when(worker.schedulePeriodically(any(), anyLong(), anyLong(), any())).thenAnswer(inv -> {
            Runnable runnable = inv.getArgument(0);
            runnable.run();
            return schedulePeriodic;
        });

        Scheduler io = PowerMockito.mock(Scheduler.class);
        PowerMockito.when(io.createWorker()).thenReturn(worker);

        PowerMockito.mockStatic(Schedulers.class);
        PowerMockito.when(Schedulers.io()).thenReturn(io);
        PowerMockito.when(Schedulers.computation()).thenCallRealMethod();
        PowerMockito.when(Schedulers.newThread()).thenCallRealMethod();
        PowerMockito.when(Schedulers.trampoline()).thenCallRealMethod();

        return Pair.of(worker, schedulePeriodic);
    }

    private Pair<ModuleHealthCheck, AtomicInteger> startModuleHealthCheck(int delay) {
        TLContext tlContext = PowerMockito.mock(TLContext.class);

        AtomicInteger counter = new AtomicInteger();
        TLApplicationModuleHolder holder = new AppModuleHolder(counter, delay);

        ModuleHealthCheck moduleHealthCheck = new ModuleHealthCheck(moduleContext, circuitBreakerRegistry, logger);
        moduleHealthCheck.start((name) -> Maybe.just(tlContext), holder);
        return Pair.of(moduleHealthCheck, counter);
    }

    private static class AppModuleHolder implements TLApplicationModuleHolder {

        private final AtomicInteger counter;
        private final int delay;

        AppModuleHolder(AtomicInteger counter, int delay) {
            this.counter = counter;
            this.delay = delay;
        }

        @Override
        public String loggerName() {
            return getClass().getName();
        }

        @Override
        public Set<String> dataObjects() {
            return null;
        }

        @Override
        public Set<String> nonPersistentObject() {
            return null;
        }

        @Override
        public boolean linking() {
            return false;
        }

        @Override
        public Set<String> linkingOff() {
            return null;
        }

        @Override
        public Completable onStart(TLContext context) {
            return null;
        }

        @Override
        public Completable onConfigChange(TLContext context) {
            return null;
        }

        @Override
        public Completable onHealthCheck(TLContext context) {
            return Completable.fromAction(() -> {
                counter.incrementAndGet();
                TestUtils.sleep(delay);
            });
        }

        @Override
        public Completable onFinish(TLContext context) {
            return null;
        }
    }
}
