package com.tracelink.dnp.sdk.memos;

import com.tracelink.dnp.api.models.TLJsonObject;
import io.reactivex.rxjava3.core.Completable;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RPatternTopicRx;
import org.redisson.api.RReliableTopicRx;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

@SuppressWarnings("unchecked")
public class MemoListenerCollectionTest {

    private MemoListenerCollection listenerCollection;

    @Before
    public void beforeEach() {
        listenerCollection = new MemoListenerCollection();
    }

    @Test
    public void testAddListenerReliableTopic() {
        TLMessageListener<TLJsonObject> listener = Mockito.mock(TLMessageListener.class);
        RReliableTopicRx redisTopic = Mockito.mock(RReliableTopicRx.class);
        String listenerId = uuid();
        String cacheId = listenerCollection.addListener(listener, redisTopic, listenerId);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(cacheId, is(not(listenerId)));

        var listenerMap = listenerCollection.getRedisListenerMap();
        assertThat(listenerMap.containsKey(cacheId), is(true));
        assertThat(listenerMap.get(cacheId), is(instanceOf(RedisReliableTopicInfo.class)));
    }

    @Test
    public void testAddListenerPatternTopic() {
        TLMessageListener<TLJsonObject> listener = Mockito.mock(TLMessageListener.class);
        RPatternTopicRx redisTopic = Mockito.mock(RPatternTopicRx.class);
        int listenerId = 12345;
        String cacheId = listenerCollection.addListener(listener, redisTopic, listenerId);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(cacheId, is(not(listenerId)));

        var listenerMap = listenerCollection.getRedisListenerMap();
        assertThat(listenerMap.containsKey(cacheId), is(true));
        assertThat(listenerMap.get(cacheId), is(instanceOf(RedisPatternTopicInfo.class)));
    }

    @Test
    public void testRemoveListenerFound() {
        TLMessageListener<TLJsonObject> listener = Mockito.mock(TLMessageListener.class);
        RReliableTopicRx redisTopic = Mockito.mock(RReliableTopicRx.class);
        Mockito.when(redisTopic.removeListener(anyString())).thenReturn(Completable.complete());
        String listenerId = uuid();

        String cacheId = listenerCollection.addListener(listener, redisTopic, listenerId);
        listenerCollection.removeListener(cacheId)
                .test()
                .assertNoErrors()
                .assertValue(cacheId);

        var listenerMap = listenerCollection.getRedisListenerMap();
        assertThat(listenerMap.containsKey(cacheId), is(false));
    }

    @Test
    public void testRemoveListenerNotFound() {
        listenerCollection.removeListener(uuid())
                .test()
                .assertNoErrors()
                .assertComplete();
    }

    @Test
    public void testClose() {
        TLMessageListener<TLJsonObject> listener = Mockito.mock(TLMessageListener.class);
        RReliableTopicRx reliableTopicRx = Mockito.mock(RReliableTopicRx.class);
        Mockito.when(reliableTopicRx.removeListener(anyString())).thenReturn(Completable.complete());
        String listenerIdStr = uuid();
        String cacheId0 = listenerCollection.addListener(listener, reliableTopicRx, listenerIdStr);

        RPatternTopicRx patternTopicRx = Mockito.mock(RPatternTopicRx.class);
        int listenerId = 12345;
        String cacheId1 = listenerCollection.addListener(listener, patternTopicRx, listenerId);

        listenerCollection.close();
        var listenerMap = listenerCollection.getRedisListenerMap();
        assertThat(listenerMap.containsKey(cacheId0), is(false));
        assertThat(listenerMap.containsKey(cacheId1), is(false));
        assertThat(listenerMap.isEmpty(), is(true));

        Mockito.verify(reliableTopicRx).removeListener(eq(listenerIdStr));
        Mockito.verify(patternTopicRx).removeListener(eq(listenerId));
        Mockito.verify(listener, Mockito.times(2)).close();
    }
}
