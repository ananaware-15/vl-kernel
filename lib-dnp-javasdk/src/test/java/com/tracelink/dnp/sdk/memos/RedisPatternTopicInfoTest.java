package com.tracelink.dnp.sdk.memos;

import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RPatternTopicRx;

public class RedisPatternTopicInfoTest {

    @Test
    public void testClose() {
        RPatternTopicRx topicRx = Mockito.mock(RPatternTopicRx.class);
        int listenerId = 12345;
        RedisPatternTopicInfo info = new RedisPatternTopicInfo(topicRx, listenerId);
        info.close().test().assertNoErrors().assertComplete();
        Mockito.verify(topicRx).removeListener(listenerId);
    }
}
