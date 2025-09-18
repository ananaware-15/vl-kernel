package com.tracelink.dnp.sdk.memos;

import com.tracelink.dnp.api.models.TLJsonObject;
import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RPatternTopicRx;

public class RedisPatternTopicInfoTest {

    @SuppressWarnings("unchecked")
    @Test
    public void testClose() {
        TLMessageListener<TLJsonObject> listener = Mockito.mock(TLMessageListener.class);
        RPatternTopicRx topicRx = Mockito.mock(RPatternTopicRx.class);
        int listenerId = 12345;
        RedisPatternTopicInfo info = new RedisPatternTopicInfo(listener, topicRx, listenerId);
        info.close().test().assertNoErrors().assertComplete();
        Mockito.verify(topicRx).removeListener(listenerId);
        Mockito.verify(listener).close();
    }
}
