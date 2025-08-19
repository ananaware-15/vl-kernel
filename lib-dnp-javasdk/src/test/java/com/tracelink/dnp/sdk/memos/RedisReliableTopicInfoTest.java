package com.tracelink.dnp.sdk.memos;

import io.reactivex.rxjava3.core.Completable;
import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RReliableTopicRx;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.anyString;

public class RedisReliableTopicInfoTest {

    @Test
    public void testClose() {
        RReliableTopicRx topicRx = Mockito.mock(RReliableTopicRx.class);
        Mockito.when(topicRx.removeListener(anyString())).thenReturn(Completable.complete());
        String listenerId = uuid();
        RedisReliableTopicInfo info = new RedisReliableTopicInfo(topicRx, listenerId);
        info.close().test().assertNoErrors().assertComplete();
        Mockito.verify(topicRx).removeListener(listenerId);
    }
}
