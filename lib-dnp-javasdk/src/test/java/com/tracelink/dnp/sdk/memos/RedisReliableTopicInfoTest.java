package com.tracelink.dnp.sdk.memos;

import com.tracelink.dnp.api.models.TLJsonObject;
import io.reactivex.rxjava3.core.Completable;
import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RReliableTopicRx;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.anyString;

public class RedisReliableTopicInfoTest {

    @SuppressWarnings("unchecked")
    @Test
    public void testClose() {
        TLMessageListener<TLJsonObject> listener = Mockito.mock(TLMessageListener.class);
        RReliableTopicRx topicRx = Mockito.mock(RReliableTopicRx.class);
        Mockito.when(topicRx.removeListener(anyString())).thenReturn(Completable.complete());
        String listenerId = uuid();
        RedisReliableTopicInfo info = new RedisReliableTopicInfo(listener, topicRx, listenerId);
        info.close().test().assertNoErrors().assertComplete();
        Mockito.verify(topicRx).removeListener(listenerId);
        Mockito.verify(listener).close();
    }
}
