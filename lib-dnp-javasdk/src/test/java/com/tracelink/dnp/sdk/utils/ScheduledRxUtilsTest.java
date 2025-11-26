package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.impl.VertxThread;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({ScheduledRxUtils.class})
public class ScheduledRxUtilsTest {

    private final String exceptionFormat = "X is too large (%d)";
    private final ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
    private final AtomicReference<String> workerThreadName = new AtomicReference<>();

    @BeforeClass
    public static void beforeAll() {
        ExecutorService executorService = Executors.newFixedThreadPool(10);
        var scheduler = Schedulers.from(executorService);
        RxJavaPlugins.setIoSchedulerHandler(s -> scheduler);
    }

    @Before
    public void beforeEach() {
        workerThreadName.set(null);
    }

    @Test
    public void testTryFromSingle() {
        String startName = Thread.currentThread().getName();

        int x = 1;
        Single<Integer> work = Single.fromCallable(() -> doWork(x));
        Try<Integer> workResTry = ScheduledRxUtils.tryFromSingle(work);
        assertThat(workResTry.isSuccess(), is(true));
        assertThat(workResTry.get(), is(x + 1));

        assertThat(workerThreadName.get(), is(not(emptyOrNullString())));
        assertThat(workerThreadName.get(), is(not(startName)));
    }

    @Test
    public void testTryFromSingleError() {
        String startName = Thread.currentThread().getName();

        int x = 100;
        Single<Integer> work = Single.fromCallable(() -> doWork(x));
        Try<Integer> workResTry = ScheduledRxUtils.tryFromSingle(work);
        assertThat(workResTry.isSuccess(), is(false));
        assertThat(workResTry.getCause(), instanceOf(BadRequestException.class));
        assertThat(workResTry.getCause().getMessage(), is(String.format(exceptionFormat, x)));

        assertThat(workerThreadName.get(), is(not(emptyOrNullString())));
        assertThat(workerThreadName.get(), is(not(startName)));
    }

    @Test
    public void testTryFromCompletable() {
        String startName = Thread.currentThread().getName();

        int x = 2;
        Completable work = Completable.fromAction(() -> doWork(x));
        Try<Void> workResTry = ScheduledRxUtils.tryFromCompletable(work);
        assertThat(workResTry.isSuccess(), is(true));

        assertThat(workerThreadName.get(), is(not(emptyOrNullString())));
        assertThat(workerThreadName.get(), is(not(startName)));
    }

    @Test
    public void testTryFromCompletableError() {
        String startName = Thread.currentThread().getName();

        int x = 200;
        Completable work = Completable.fromAction(() -> doWork(x));
        Try<Void> workResTry = ScheduledRxUtils.tryFromCompletable(work);
        assertThat(workResTry.isSuccess(), is(false));
        assertThat(workResTry.getCause(), instanceOf(BadRequestException.class));
        assertThat(workResTry.getCause().getMessage(), is(String.format(exceptionFormat, x)));

        assertThat(workerThreadName.get(), is(not(emptyOrNullString())));
        assertThat(workerThreadName.get(), is(not(startName)));
    }

    @Test
    public void testCheckThreadFailure() throws Exception {
        VertxThread vertxThread = PowerMockito.mock(VertxThread.class);
        PowerMockito.when(vertxThread.isWorker()).thenReturn(false);

        PowerMockito.mockStatic(ScheduledRxUtils.class);
        PowerMockito.when(ScheduledRxUtils.class, "currentThread").thenReturn(vertxThread);
        PowerMockito.when(ScheduledRxUtils.tryFromCompletable(any(Completable.class))).thenCallRealMethod();
        PowerMockito.when(ScheduledRxUtils.class, "checkThread").thenCallRealMethod();

        int x = 3;
        Completable work = Completable.fromAction(() -> doWork(x));
        Try<Void> workResTry = ScheduledRxUtils.tryFromCompletable(work);
        assertThat(workResTry.isSuccess(), is(false));
        assertThat(workResTry.getCause(), instanceOf(InternalServerErrorException.class));
        assertThat(workerThreadName.get(), is(emptyOrNullString()));
    }

    private int doWork(int x) throws DnpException {
        workerThreadName.set(Thread.currentThread().getName());
        logger.info("[{}] DoWork {}", workerThreadName.get(), x);
        if (x > 10) {
            throw new BadRequestException(String.format(exceptionFormat, x));
        }

        Try.run(() -> Thread.sleep(1000));
        return x + 1;
    }
}
