package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.redisclient.lock.impl.LockClientRxImpl;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import org.opensearch.action.support.master.AcknowledgedResponse;
import org.opensearch.client.IndicesClient;
import org.opensearch.client.RestHighLevelClient;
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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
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

        ElasticsearchUtils.pushESMappingForModuleWithLock(source,
                Pair.of(List.of("testMapping1","testMapping2"), List.of("vdbMapping")), null, redisClient, contextLogger);

        verify(redisClient, times(1)).rxGetKey(anyString(), any());

        ArgumentCaptor<Object> captorArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> captorArg2 = ArgumentCaptor.forClass(Object.class);

        ArgumentCaptor<String> captorInfo = ArgumentCaptor.forClass(String.class);
        verify(contextLogger, atLeastOnce()).debug(captorInfo.capture(), captorArg1.capture(), captorArg2.capture());
        List<String> capturedLogInfo = captorInfo.getAllValues();
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Mapping already pushed by another pod, skipping further steps")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Lock acquired with lockName:")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Mapping successfully pushed for lock:")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Lock released for lock:")).findAny().isPresent());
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
        RestHighLevelClient restHighLevelClient = mock(RestHighLevelClient.class);
        PowerMockito.mockStatic(ElasticsearchUtils.class);
        PowerMockito.when(ElasticsearchUtils.makeMappingRequest(any(),
                anyString(), any(), any())).thenReturn(new AcknowledgedResponse(true));
        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), any())).thenCallRealMethod();
        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), anyString(), any())).thenCallRealMethod();
        ElasticsearchUtils.pushESMappingForModuleWithLock(source,
                Pair.of(List.of("testMapping1","testMapping2"), List.of("vdbMapping")), restHighLevelClient, redisClient, contextLogger);
        ArgumentCaptor<Object> captorArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> captorArg2 = ArgumentCaptor.forClass(Object.class);

        ArgumentCaptor<String> captorInfo = ArgumentCaptor.forClass(String.class);
        verify(contextLogger, atLeastOnce()).debug(captorInfo.capture(), captorArg1.capture());
        List<String> capturedLogInfo = captorInfo.getAllValues();
        capturedLogInfo.stream().forEach(c -> System.out.println(c));
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Attempting to push mapping for UUID:")).findAny().isPresent());
    }

    /**
     * Tests that when a timeout occurs while acquiring a lock for pushing ES mapping,
     * a warning message is logged with the appropriate UUID, lock name, and timeout details.
     */
    @Test
    public void testThreadWaitingAfterTimeout() throws Exception {
        DnpContextRx dnpContextRx = mock(DnpContextRxImpl.class);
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

        PowerMockito.mockStatic(ElasticsearchUtils.class);

        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), any())).thenCallRealMethod();
        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), anyString(), any())).thenCallRealMethod();
        PowerMockito.when(ElasticsearchUtils.checkRedisForSuccessEntry(any(), anyString(), any())).thenReturn(Single.just("nil"));
        PowerMockito.when(ElasticsearchUtils.acquireLock(any(), anyString(), any(), anyString(),anyLong())).thenCallRealMethod();

        PowerMockito.when(ElasticsearchUtils.generateLockName(any(), anyString())).thenReturn("sameLockNameForThisUnitTest");
        PowerMockito.doCallRealMethod().when(ElasticsearchUtils.class,
                "generateLockName",
                any(DnpContextBuilder.class),
                any());

        ElasticsearchUtils
                .pushESMappingForModuleWithLock(dnpContextRx,
                        Pair.of(List.of("vdbTestMapping1","vdbTestMapping2"), List.of("esTestMapping1","esTestMapping2")),
                        null, null, contextLogger);

        // Verify the specific warning message was logged
        verify(contextLogger, times(1)).warn(
                eq("Timeout while acquiring lock with UUID: {}, lockName: {}, Message: {}"),
                anyString(), // UUID
                anyString(), // lockName
                any() // Message
        );
    }

    /**
     * Tests that dynamic false is getting added in the mappings
     */
    @Test
    public void testPerformMappingUpdateAddsDynamicFalseToMappings() throws Exception {
        DnpContextRx dnpContextRx = mock(DnpContextRxImpl.class);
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
        doReturn(Single.just(mockLockClientRx))
                .when(mockLockClientRx).tryAcquire(anyLong(), anyLong(), any());

        PowerMockito.mockStatic(ElasticsearchUtils.class);

        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), any())).thenCallRealMethod();
        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), anyString(), any())).thenCallRealMethod();
        PowerMockito.when(ElasticsearchUtils.checkRedisForSuccessEntry(any(), anyString(), any())).thenReturn(Single.just("nil"));
        PowerMockito.when(ElasticsearchUtils.acquireLock(any(), anyString(), any(), anyString(), anyLong())).thenCallRealMethod();
        PowerMockito.doCallRealMethod().when(ElasticsearchUtils.class,
                "performMappingUpdate",
                any(), any(), any(), anyString(), any(), any(), anyString(), anyBoolean());

        PowerMockito.when(ElasticsearchUtils.generateLockName(any(), anyString())).thenReturn("sameLockNameForThisUnitTest");
        PowerMockito.doCallRealMethod().when(ElasticsearchUtils.class,
                "generateLockName",
                any(DnpContextBuilder.class),
                any());

        // Mock the loadElasticsearchMapping method to capture the arguments
        PowerMockito.when(ElasticsearchUtils.loadElasticsearchMapping(any(), any(), any(), anyBoolean(), anyBoolean()))
                .thenReturn(new ArrayList<>());

        List<String> esMapping = new ArrayList<>();
        esMapping.add("esTestMapping1");
        esMapping.add("esTestMapping2");

        List<String> vdbMapping = new ArrayList<>();
        vdbMapping.add("vdbTestMapping1");
        vdbMapping.add("vdbTestMapping2");

        // Create the pair with the original lists
        Pair<List<String>, List<String>> mappingPair = Pair.of(esMapping, vdbMapping);

        ElasticsearchUtils
                .pushESMappingForModuleWithLock(dnpContextRx,
                        mappingPair,
                        null, redisClient, contextLogger);

        // Verify that "{\"dynamic\": false}" was added to both lists
        assertTrue("ES mapping should contain dynamic false",
                esMapping.contains("{\"dynamic\": false}"));
        assertTrue("VDB mapping should contain dynamic false",
                vdbMapping.contains("{\"dynamic\": false}"));

        // Verify the expected size (original + 1 for dynamic false)
        assertEquals("ES mapping should have 3 elements", 3, esMapping.size());
        assertEquals("VDB mapping should have 3 elements", 3, vdbMapping.size());
    }

    public void testThreadWaitingAfterTimeoutAsAnotherThreadInProcessOfPushingMapping() throws Exception {
        DnpContextRx dnpContextRx = mock(DnpContextRxImpl.class);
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
        PowerMockito.mockStatic(ElasticsearchUtils.class);

        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), any())).thenCallRealMethod();
        PowerMockito.when(ElasticsearchUtils.pushESMappingForModuleWithLock(any(), any(), any(), any(), anyString(), any())).thenCallRealMethod();
        PowerMockito.when(ElasticsearchUtils.checkRedisForSuccessEntry(any(), anyString(), any())).thenReturn(Single.just("nil"));
        PowerMockito.when(ElasticsearchUtils.acquireLock(any(), anyString(), any(), anyString(), anyLong())).thenReturn(Single.error(new TimeoutException()));

        PowerMockito.when(ElasticsearchUtils.generateLockName(any(), anyString())).thenReturn("sameLockNameForThisUnitTest");
        PowerMockito.doCallRealMethod().when(ElasticsearchUtils.class,
                "generateLockName",
                any(DnpContextBuilder.class),
                any(TransportClientRx.class),
                any(ConfigurationClient.class));

        ElasticsearchUtils
                .pushESMappingForModuleWithLock(dnpContextRx,
                        Pair.of(List.of("testMapping1","testMapping2"), List.of("vdbMapping")), null, null, contextLogger);
        Runnable task1 = () -> {
            try {
                ElasticsearchUtils
                        .pushESMappingForModuleWithLock(dnpContextRx,
                                Pair.of(List.of("testMapping1","testMapping2"), List.of("vdbMapping")), null, null, contextLogger);
            } catch (InternalServerErrorException e) {
                throw new RuntimeException(e);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        };
        executor.execute(task1);



        ElasticsearchUtils.pushESMappingForModuleWithLock(dnpContextRx,
                Pair.of(List.of("testMapping1","testMapping2"), List.of("vdbMapping")), null, redisClient, contextLogger);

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
        List<String> capturedLogInfo = captorInfo.getAllValues();
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Lock acquired with lockName:")).findAny().isPresent());
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Mapping successfully pushed for type:")).findAny().isPresent());
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Lock released lock:")).findAny().isPresent());
        executor.shutdown();
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
