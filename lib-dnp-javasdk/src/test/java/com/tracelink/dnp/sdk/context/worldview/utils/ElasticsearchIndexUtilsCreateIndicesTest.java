package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Single;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchIndexUtils.class, RestHighLevelClient.class, SubTypeUtils.class, SynchronizationClientRx.class,
        LockClientRx.class, ElasticsearchUtils.class})
public class ElasticsearchIndexUtilsCreateIndicesTest extends ContextTestHelper {

    @Mock
    LockClientRx mockLockClientRx;
    private final RedisClient redisClient = mock(RedisClient.class);
    private final RestHighLevelClient restHighLevelClient = mock(RestHighLevelClient.class);

    @Test
    public void createIndicesSuccess() throws Exception {
        when(redisClient.rxGetHashFieldValue(anyString(), anyString())).thenReturn(Single.just("120d"));
        var modifiedPolicy = ElasticsearchIndexUtils.getElasticsearchFile(ESIndexTypeEnum.WRITE_ONCE, "policy")
                .map(componentDef -> {
                    String alias = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_write";
                    return ElasticsearchIndexUtils.updateTransitionPeriod(componentDef, alias, redisClient);
                }).get();

        Assert.assertTrue(modifiedPolicy.contains("120d"));
    }

    @Test
    public void createIndicesRedisGetFailure() throws Exception {
        when(redisClient.rxGetHashFieldValue(anyString(), anyString())).thenReturn(Single.error(new Throwable("Bad Get")));
        when(redisClient.rxSetHashWithKeyValue(anyString(), anyString(), anyString())).thenReturn(Single.just("1"));
        var modifiedPolicy = ElasticsearchIndexUtils.getElasticsearchFile(ESIndexTypeEnum.WRITE_ONCE, "policy")
                .map(componentDef -> {
                    String alias = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_write";
                    return ElasticsearchIndexUtils.updateTransitionPeriod(componentDef, alias, redisClient);
                }).get();

        Assert.assertTrue(modifiedPolicy.contains("30d"));
        verify(redisClient, times(1)).rxGetHashFieldValue(anyString(), anyString());
        verify(redisClient, times(0)).rxSetHashWithKeyValue(anyString(), anyString(), anyString());
    }

    @Test
    public void createIndicesRedisKeyNotFound() throws Exception {
        when(redisClient.rxGetHashFieldValue(anyString(), anyString())).thenReturn(Single.error(new KeyNotFoundException()));
        when(redisClient.rxSetHashWithKeyValue(anyString(), anyString(), anyString())).thenReturn(Single.just("1"));
        var modifiedPolicy = ElasticsearchIndexUtils.getElasticsearchFile(ESIndexTypeEnum.WRITE_ONCE, "policy")
                .map(componentDef -> {
                    String alias = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_write";
                    return ElasticsearchIndexUtils.updateTransitionPeriod(componentDef, alias, redisClient);
                }).get();

        Assert.assertTrue(modifiedPolicy.contains("30d"));
        verify(redisClient, times(1)).rxGetHashFieldValue(anyString(), anyString());
        verify(redisClient, times(1)).rxSetHashWithKeyValue(anyString(), anyString(), anyString());
    }

    @Test
    public void createIndicesRedisKeyNotFoundThenSetFailure() throws Exception {
        when(redisClient.rxGetHashFieldValue(anyString(), anyString())).thenReturn(Single.error(new KeyNotFoundException()));
        when(redisClient.rxSetHashWithKeyValue(anyString(), anyString(), anyString())).thenReturn(Single.error(new Throwable("Bad Set")));
        var modifiedPolicy = ElasticsearchIndexUtils.getElasticsearchFile(ESIndexTypeEnum.WRITE_ONCE, "policy")
                .map(componentDef -> {
                    String alias = BaseElasticsearchClient.getIndexByType(ESIndexTypeEnum.WRITE_ONCE) + "_write";
                    return ElasticsearchIndexUtils.updateTransitionPeriod(componentDef, alias, redisClient);
                }).get();

        Assert.assertTrue(modifiedPolicy.contains("30d"));
        verify(redisClient, times(1)).rxGetHashFieldValue(anyString(), anyString());
        verify(redisClient, times(1)).rxSetHashWithKeyValue(anyString(), anyString(), anyString());
    }

    /**
     * Test push policy with lock
     * @throws InternalServerErrorException
     * @throws InterruptedException
     */
    @Test
    public void testThreadNotPushingPolicySinceRedisContainsSuccessEntry() throws InternalServerErrorException, InterruptedException {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        doReturn(Single.just("success"))
                .when(redisClient).rxGetKey(anyString(), any());

        ElasticsearchIndexUtils.pushESPolicyWithLock(source,
                restHighLevelClient,  redisClient, "general-worldview-es", contextLogger);

        verify(redisClient, times(1)).rxGetKey(anyString(), any());

        ArgumentCaptor<Object> captorArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> captorArg2 = ArgumentCaptor.forClass(Object.class);

        ArgumentCaptor<String> captorInfo = ArgumentCaptor.forClass(String.class);
        verify(contextLogger, atLeastOnce()).debug(captorInfo.capture(), captorArg1.capture(), captorArg2.capture());
        List<String> capturedLogInfo = captorInfo.getAllValues();
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Policy already pushed by another pod, skipping further steps")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Lock acquired with lockName:")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Policy successfully pushed for lock:")).findAny().isPresent());
        assertFalse(capturedLogInfo.stream().filter(log -> log.contains("Lock released for lock:")).findAny().isPresent());
    }

    @Test
    public void testThreadPushingPolicySinceRedisDoesntContainsSuccessEntry() throws Exception {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        contextLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(this.getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(contextLogger);
        PowerMockito.when(contextLogger.createChildLogger(anyString())).thenReturn(contextLogger);
        doReturn(Single.just("nil"))
                .when(redisClient).rxGetKey(anyString(), any());
        doReturn(Single.just("OK"))
                .when(redisClient).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());

        PowerMockito.spy(ElasticsearchIndexUtils.class);
        PowerMockito.doReturn("someOpenSearchDomain").when(ElasticsearchIndexUtils.class, "getDomainName", restHighLevelClient);
        PowerMockito.doReturn(true).when(ElasticsearchIndexUtils.class, "isUltrawarmAvailable", anyString());
        PowerMockito.doNothing().when(ElasticsearchIndexUtils.class, "createIndices", any(), anyString(), any(), any());

        PowerMockito.spy(ElasticsearchUtils.class);

        ElasticsearchIndexUtils.pushESPolicyWithLock(source,
                restHighLevelClient,  redisClient, "general-worldview-es", contextLogger);

        verifyStatic(ElasticsearchIndexUtils.class, times(1));
        ElasticsearchIndexUtils.getDomainName(restHighLevelClient);

        verifyStatic(ElasticsearchIndexUtils.class, times(1));
        ElasticsearchIndexUtils.createIndices(any(), anyString(), any(), any());

        verifyStatic(ElasticsearchUtils.class, times(1));
        ElasticsearchUtils.releaseLock(any(), anyString(), any(), anyString());

        verify(redisClient, times(1)).rxGetKey(anyString(), any());
        verify(redisClient, times(1)).setKeyWithExpiry(anyString(), anyLong(), anyString(), any());

        ArgumentCaptor<Object> captorArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<String> captorInfo = ArgumentCaptor.forClass(String.class);
        verify(contextLogger, atLeastOnce()).debug(captorInfo.capture(), captorArg1.capture());
        List<String> capturedLogInfo = captorInfo.getAllValues();
        assertTrue(capturedLogInfo.stream().filter(log -> log.contains("Attempting to push policy for UUID:")).findAny().isPresent());
    }

    @Test(expected = InternalServerErrorException.class)
    public void testExceptionThrownWhenCreateIndicesReturnElasticsearchInitializationException() throws Throwable {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));

        contextLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(this.getClass()));
        PowerMockito.when(contextLogger.createChildLogger()).thenReturn(contextLogger);
        PowerMockito.when(contextLogger.createChildLogger(anyString())).thenReturn(contextLogger);
        doReturn(Single.just("nil"))
                .when(redisClient).rxGetKey(anyString(), any());

        PowerMockito.spy(ElasticsearchIndexUtils.class);
        PowerMockito.doReturn("someOpenSearchDomain").when(ElasticsearchIndexUtils.class, "getDomainName", restHighLevelClient);
        PowerMockito.doReturn(true).when(ElasticsearchIndexUtils.class, "isUltrawarmAvailable", anyString());
        PowerMockito.doThrow(new ElasticsearchInitializationException("Some mapping error")).when(ElasticsearchIndexUtils.class, "createIndices", any(), anyString(), any(), any());

        try {
            ElasticsearchIndexUtils.pushESPolicyWithLock(source,
                    restHighLevelClient,  redisClient, "general-worldview-es", contextLogger);
        } catch (RuntimeException e) {
            throw e.getCause();
        }
    }

    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }

}
