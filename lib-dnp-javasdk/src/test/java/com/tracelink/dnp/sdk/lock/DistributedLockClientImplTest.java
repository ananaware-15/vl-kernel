package com.tracelink.dnp.sdk.lock;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.lock.DistributedLockClient;
import com.tracelink.dnp.adminutils.lock.TLLock;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.shareddata.Lock;
import io.vertx.reactivex.core.shareddata.SharedData;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({DistributedLockClientImpl.class})
public class DistributedLockClientImplTest {

    @Mock
    private Vertx vertx;
    private SharedData sharedData;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DistributedLockClientImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DistributedLockClientImplTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        sharedData = mock(SharedData.class);
        vertx = mock(Vertx.class);
        PowerMockito.when(vertx.sharedData()).thenReturn(sharedData);
        Lock tlLock = mock(Lock.class);
        Mockito.doNothing().when(tlLock).release();
        Mockito.when(sharedData.rxGetLocalLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(tlLock));
        VertxUtils.getInstance().init(vertx);
    }

    @Test
    public void testAcquireLockSingleExceedingTimeout() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockSingle("SingleTestFailure", 10, TimeUnit.MINUTES)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.WAIT_TIME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);
    }

    @Test
    public void testAcquireLockSingleNegativeWaitTime() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockSingle("SingleTestFailure", -1, TimeUnit.SECONDS)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.WAIT_TIME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);

    }

    @Test
    public void testAcquireLockSingleForNullName() {
        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockSingle(null, 10, TimeUnit.MILLISECONDS)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.LOCK_NAME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);
    }

    @Test
    public void testAcquireLockSingleForEmptyName() {
        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockSingle("", 10, TimeUnit.MILLISECONDS)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.LOCK_NAME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);
    }

    @Test
    public void testAcquireLockSingleSuccess() {
        Lock tlLock = mock(Lock.class);
        Mockito.doNothing().when(tlLock).release();

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(tlLock));

        lock.acquireLockSingle("SingleTestSuccess", 1, TimeUnit.SECONDS)
                .doOnSuccess(disLock -> {
                    assertThat(disLock, is(instanceOf(TLLock.class)));
                    disLock.release();
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testAcquireLocalLockSingleSuccess() {
        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();

        lock.acquireLocalLockSingle("SingleLocalTestSuccess", 1, TimeUnit.SECONDS)
                .doOnSuccess(disLock -> {
                    assertThat(disLock, is(instanceOf(TLLock.class)));
                    disLock.release();
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testAcquireLocalLockSingleForEmptyName() {
        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();

        lock.acquireLocalLockSingle("", 10, TimeUnit.MILLISECONDS)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.LOCK_NAME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);
    }

    @Test
    public void testAcquireLocalLockSingleForNullName() {
        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();

        lock.acquireLocalLockSingle(null, 10, TimeUnit.MILLISECONDS)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.LOCK_NAME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);
    }

    @Test
    public void testAcquireLocalLockSingleNegativeWaitTime() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();

        lock.acquireLocalLockSingle("SingleLocalTestFailure", -1, TimeUnit.SECONDS)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.WAIT_TIME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);

    }

    @Test
    public void testAcquireLocalLockSingleExceedingTimeout() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();

        lock.acquireLocalLockSingle("SingleLocalTestFailure", 10, TimeUnit.MINUTES)
                .doOnError(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.WAIT_TIME_VALIDATION_MSG));
                })
                .test()
                .assertError(IllegalArgumentException.class);
    }

    @Test
    public void testAcquireTrySuccess() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockTry("TryTestSuccess", 1, TimeUnit.SECONDS)
                .onSuccess(tryLock -> assertThat(tryLock, is(instanceOf(TLLock.class))));

    }

    @Test
    public void testAcquireTryExceedingTimeOut() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockTry("SingleTestFailure", 10, TimeUnit.MINUTES)
                .onFailure(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.WAIT_TIME_VALIDATION_MSG));
                });
    }

    @Test
    public void testAcquireLockTryNegativeWaitTime() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockTry("SingleTestFailure", -1, TimeUnit.SECONDS)
                .onFailure(disLock -> {
                    assertTrue(disLock instanceof IllegalArgumentException);
                    assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.WAIT_TIME_VALIDATION_MSG));
                });
    }

    @Test
    public void testAcquireLockTryForNullName() {
        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockTry(null, 10, TimeUnit.MILLISECONDS)
                .onFailure(disLock -> {
                            assertTrue(disLock instanceof IllegalArgumentException);
                            assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.LOCK_NAME_VALIDATION_MSG));
                        });
    }

    @Test
    public void testAcquireLockTryForEmptyName() {
        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockTry("", 10, TimeUnit.MILLISECONDS)
                .onFailure(disLock -> {
                            assertTrue(disLock instanceof IllegalArgumentException);
                            assertTrue(disLock.getMessage().contains(DistributedLockClientImpl.LOCK_NAME_VALIDATION_MSG));
                        });
    }

    @Test
    public void testAcquireTryWithoutTimeout() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockTry("DefaultTest")
                .onSuccess(tryLock -> assertThat(tryLock, is(instanceOf(TLLock.class))));

    }

    @Test
    public void testAcquireSingleWithoutTimeout() {

        DistributedLockClient lock = new DistributedLockClientProviderImpl().getClient();
        Mockito.when(sharedData.rxGetLockWithTimeout(Mockito.any(String.class), Mockito.any(Long.class)))
                .thenReturn(Single.just(mock(Lock.class)));

        lock.acquireLockSingle("DefaultTest")
                .doOnSuccess(tryLock -> assertThat(tryLock, is(instanceOf(TLLock.class))))
                .test()
                .assertNoErrors();
    }
}
