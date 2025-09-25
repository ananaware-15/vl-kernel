package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.redis.RedisClient;
import io.reactivex.Single;
import org.junit.Assert;
import org.junit.Test;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ElasticsearchIndexUtilsCreateIndicesTest {

    private final RedisClient redisClient = mock(RedisClient.class);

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

}
