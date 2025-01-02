package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.redisclient.lock.impl.LockClientRxImpl;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Single;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.*;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, RestHighLevelClient.class, SubTypeUtils.class, SynchronizationClientRx.class,
        LockClientRx.class})
public class ElasticsearchUtilLockTest extends ContextTestHelper {

    @Mock
    LockClientRx mockLockClientRx;

    @Before
    public void before() throws Exception {
        super.beforeEach();
        mockFeatureToggleClient();
    }

    @Test
    public void testThreadNotPushingMappingSinceRedisContainsSuccessEntry() throws InternalServerErrorException, InterruptedException {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));
        redisClient = mock(RedisClient.class);
        doReturn(Single.just("success"))
                .when(redisClient).rxGetKey(anyString(), any());
        ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.MUTABLE,
                "testMapping", null, redisClient, contextLogger);
        verify(redisClient, times(1)).rxGetKey(anyString(), any());
        verify(contextLogger).debug("Not pushing the mapping again since, it has already been pushed by another pod");

        ArgumentCaptor<Object> captorArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> captorArg2 = ArgumentCaptor.forClass(Object.class);

        ArgumentCaptor<String> captorInfo = ArgumentCaptor.forClass(String.class);
        verify(contextLogger, atLeastOnce()).info(captorInfo.capture(), captorArg1.capture(), captorArg2.capture());
        List<String> capturedLogInfo = captorInfo.getAllValues();
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Lock acquired with lockName:")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Mapping successfully pushed for type:")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Lock released lock:")).findAny().isPresent());
    }

    @Test
    public void testThreadPushingMappingSinceRedisDoesntContainsSuccessEntry() throws InternalServerErrorException, InterruptedException {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));
        redisClient = mock(RedisClient.class);
        contextLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(this.getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(contextLogger);
        PowerMockito.when(contextLogger.createChildLogger(anyString())).thenReturn(contextLogger);
        doReturn(Single.just("nil"))
                .when(redisClient).rxGetKey(anyString(), any());
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.MUTABLE,
                "testMapping", null, redisClient, contextLogger);
        verify(redisClient, times(1)).rxGetKey(anyString(), any());
        verify(redisClient, times(1)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());
        ArgumentCaptor<Object> captorArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> captorArg2 = ArgumentCaptor.forClass(Object.class);

        ArgumentCaptor<String> captorInfo = ArgumentCaptor.forClass(String.class);
        verify(contextLogger, atLeastOnce()).info(captorInfo.capture(), captorArg1.capture(), captorArg2.capture());
        List<String> capturedLogInfo = captorInfo.getAllValues();
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Lock acquired with lockName:")).findAny().isPresent());
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Mapping successfully pushed for type:")).findAny().isPresent());
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Lock released lock:")).findAny().isPresent());
    }


    public void testThreadWaitingAfterTimeoutAsAnotherThreadInProcessOfPushingMapping() throws InternalServerErrorException, InterruptedException {
        DnpContextRx dnpContextRx = mock(DnpContextRx.class);
        redisClient = mock(RedisClient.class);
        contextLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(this.getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(contextLogger);
        PowerMockito.when(contextLogger.createChildLogger(anyString())).thenReturn(contextLogger);
        doReturn(Single.just("nil"))
                .when(redisClient).rxGetKey(anyString(), any());
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());

        mockLockClientRx = Mockito.mock(LockClientRxImpl.class);
        SynchronizationClientRx mockSynchronizationClientRx = mock(SynchronizationClientRx.class);

        PowerMockito.when(dnpContextRx.synchronization())
                        .thenReturn(mockSynchronizationClientRx);

        PowerMockito.when(mockSynchronizationClientRx
                        .lock(anyString(), any(EnumSet.class)))
                .thenReturn(mockLockClientRx);


        doReturn(Single.error(new TimeoutException()))
                .when(mockLockClientRx).tryAcquire(anyLong(), anyLong(), any());
        ExecutorService executor = Executors.newFixedThreadPool(1);
        Runnable task1 = () -> {
            try {
                ElasticsearchUtils
                        .makeMappingRequestWithLock(dnpContextRx, ESIndexTypeEnum.MUTABLE,
                                "testMapping", null, null, contextLogger);
            } catch (InternalServerErrorException e) {
                throw new RuntimeException(e);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        };
        executor.execute(task1);

        executor.shutdown();
        ElasticsearchUtils.makeMappingRequestWithLock(dnpContextRx, ESIndexTypeEnum.MUTABLE,
                "testMapping", null, redisClient, contextLogger);
        verify(redisClient, times(1)).rxGetKey(anyString(), any());

        ArgumentCaptor<Object> captorArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> captorArg2 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> captorArg3 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<String> captorInfo = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> captorDebug = ArgumentCaptor.forClass(String.class);
        verify(contextLogger, atLeastOnce()).info(captorInfo.capture(), captorArg1.capture(), captorArg2.capture());
        verify(contextLogger, atLeastOnce()).debug(captorDebug.capture(), captorArg1.capture(), captorArg2.capture(), captorArg3.capture());

        List<String> capturedLogDebug = captorDebug.getAllValues();
        assertTrue(capturedLogDebug.stream().filter(log -> log.contains("TimeoutException while acquiring lock:")).findAny().isPresent());

        //After 3000 milliseconds wait this will be called again.
        Thread.sleep(1000);
        ArgumentCaptor<String> captorDebug2 = ArgumentCaptor.forClass(String.class);

        verify(contextLogger, atLeastOnce()).debug(captorDebug2.capture(), captorArg1.capture(), captorArg2.capture(), captorArg3.capture());

        List<String> capturedLogDebug2 = captorDebug2.getAllValues();
        assertTrue(capturedLogDebug2.stream().filter(log -> log.contains("TimeoutException while acquiring lock:")).findAny().isPresent());
        Thread.sleep(1000);
//        List<String> capturedLogInfo = captorInfo.getAllValues();
//        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Lock acquired with lockName:")).findAny().isPresent());
//        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Mapping successfully pushed for type:")).findAny().isPresent());
//        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Lock released lock:")).findAny().isPresent());
    }

    @Test
    public void testLock() throws Exception {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());

        ExecutorService executor = Executors.newFixedThreadPool(3);

        // Callable task to execute the first mapping request
        Callable<Void> task1 = () -> {
            ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.MUTABLE, "testMapping", null, null, logger);
            return null;
        };

        // Callable task to execute the second mapping request
        Callable<Void> task2 = () -> {
            ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.WRITE_ONCE, "testMapping 2", null, null, logger);
            return null;
        };

        // Callable task to execute the second mapping request
        Callable<Void> task3 = () -> {
            ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.MUTABLE, "testMapping 3", null, null, logger);
            return null;
        };

        // Execute both tasks in parallel
        List<Callable<Void>> tasks = Arrays.asList(task1, task2, task3);
        List<Future<Void>> futures = executor.invokeAll(tasks);

        // Wait for both tasks to complete and check results
        for (Future<Void> future : futures) {
            try {
                future.get();  // This will throw an exception if the task failed
            } catch (ExecutionException e) {
                System.out.println("Task failed: " + e.getCause().getMessage());
            }
        }

        executor.shutdown();
    }



    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
