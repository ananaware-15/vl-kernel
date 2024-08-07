package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CALLING_APP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PRODUCER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SIZE_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({RedisClientHolder.class})
public class MPFPartitionGroupInfoRetrieverTest {

    private static Vertx vertx;
    protected RedisClient redisClient = PowerMockito.mock(RedisClient.class);
    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFPartitionGroupInfoRetrieverTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFPartitionGroupInfoRetrieverTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        vertx = mock(Vertx.class);
        mockStatic(RedisClientHolder.class);
        redisClient = PowerMockito.mock(RedisClient.class);
        when(RedisClientHolder.getInstance(any())).thenReturn(redisClient);
        ActionFetchMessageTopicMessageTopicTypeDef topicTypeDef = new ActionFetchMessageTopicMessageTopicTypeDef();
        List<PartitionGroup> pgs = new ArrayList<>();
        List<PartitionGroupRangeTypeDefinition> ranges = new ArrayList<>();
        PartitionGroupRangeTypeDefinition range1 = new PartitionGroupRangeTypeDefinition().withStartIndex(0).withEndIndex(2);
        ranges.add(range1);
        PartitionGroup myPg = new PartitionGroup().withName("myPg").withRanges(ranges);
        pgs.add(myPg);
        topicTypeDef.setPartitionGroups(pgs);
        topicTypeDef.setNumberPartitions(10);
        PowerMockito.when(redisClient.rxGetHashFieldValue(anyString(), eq("myTopic")))
                .thenReturn(Single.just(Json.encode(topicTypeDef)));

        ActionFetchMessageTopicMessageTopicTypeDef topicTypeDef2 = new ActionFetchMessageTopicMessageTopicTypeDef();
        List<PartitionGroup> pgs2 = new ArrayList<>();
        List<PartitionGroupRangeTypeDefinition> ranges2 = new ArrayList<>();
        List<PartitionGroupRangeTypeDefinition> defaultRanges = new ArrayList<>();
        PartitionGroupRangeTypeDefinition range2 = new PartitionGroupRangeTypeDefinition().withStartIndex(0).withEndIndex(1);
        PartitionGroupRangeTypeDefinition defaultRange = new PartitionGroupRangeTypeDefinition().withStartIndex(2).withEndIndex(9);
        ranges2.add(range2);
        defaultRanges.add(defaultRange);
        PartitionGroup myPg2 = new PartitionGroup().withName("myPg").withRanges(ranges2);
        PartitionGroup defaultPg = new PartitionGroup().withName(DEFAULT_PARTITION_GROUP).withRanges(defaultRanges);
        pgs2.add(myPg2);
        pgs2.add(defaultPg);
        topicTypeDef2.setPartitionGroups(pgs2);
        topicTypeDef2.setNumberPartitions(10);
        PowerMockito.when(redisClient.rxGetHashFieldValue(anyString(), eq("myTopic2")))
                .thenReturn(Single.just(Json.encode(topicTypeDef2)));
    }

    @Test
    public void mpfPartitionGroupInfoRetrieverTest() {
        MPFPartitionGroupInfoRetriever.getInstance().init(vertx);
        MPFPartitionGroupInfoRetriever.getInstance().getConfigForMessageTopic("myTopic")
                .test().assertNoErrors();
        Map<String, PartitionGroup> myPgs = MPFPartitionGroupInfoRetriever.getInstance().getPartitionGroupsFromCache("myTopic");
        Assert.assertNotNull(myPgs.get("myPg"));
        Assert.assertEquals(0, myPgs.get("myPg").getRanges().get(0).getStartIndex().intValue());
        Assert.assertEquals(2, myPgs.get("myPg").getRanges().get(0).getEndIndex().intValue());
        Assert.assertNotNull(myPgs.get(DEFAULT_PARTITION_GROUP));
        Assert.assertEquals(3, myPgs.get(DEFAULT_PARTITION_GROUP).getRanges().get(0).getStartIndex().intValue());
        Assert.assertEquals(9, myPgs.get(DEFAULT_PARTITION_GROUP).getRanges().get(0).getEndIndex().intValue());
    }

    @Test
    public void mpfPartitionGroupInfoRetrieverDefaultExistsTest() {
        MPFPartitionGroupInfoRetriever.getInstance().init(vertx);
        MPFPartitionGroupInfoRetriever.getInstance().getConfigForMessageTopic("myTopic2")
                .test().assertNoErrors();
        Map<String, PartitionGroup> myPgs = MPFPartitionGroupInfoRetriever.getInstance().getPartitionGroupsFromCache("myTopic2");
        Assert.assertEquals(0, myPgs.get("myPg").getRanges().get(0).getStartIndex().intValue());
        Assert.assertEquals(1, myPgs.get("myPg").getRanges().get(0).getEndIndex().intValue());
        Assert.assertNotNull(myPgs.get(DEFAULT_PARTITION_GROUP));
        Assert.assertEquals(2, myPgs.get(DEFAULT_PARTITION_GROUP).getRanges().get(0).getStartIndex().intValue());
        Assert.assertEquals(9, myPgs.get(DEFAULT_PARTITION_GROUP).getRanges().get(0).getEndIndex().intValue());
    }

    @Test
    public void mpfPartitionGroupInfoRetrieverTestFail() {
        MPFPartitionGroupInfoRetriever.getInstance().init(vertx);
        try {
            MPFPartitionGroupInfoRetriever.getInstance().getPartitionGroupsFromCache("myTopic");
            Assert.fail("Should not reach this");
        } catch(Exception e) {
            Assert.assertEquals("Failed to retrieve partitionGroupInfo for topic myTopic. Cache failed to load.", e.getMessage());
        }
    }

    @Test
    public void incrementProducerPartitionCounterTest() throws Exception {
        Counter counter = mock(Counter.class);
        MetricRegistry metricRegistry = mock(MetricRegistry.class);
        when(metricRegistry.counter(anyString(), anyList())).thenReturn(counter);

        String topic = "topic";
        String pg = "pg";
        int partition = 5;
        String app = "app";
        String sizeBucket = "10.0 KB - 50.0 KB";

        MPFPartitionGroupInfoRetriever.getInstance().init(vertx);
        Whitebox.setInternalState(MPFPartitionGroupInfoRetriever.getInstance(), "metricRegistry", metricRegistry);
        MPFPartitionGroupInfoRetriever.getInstance().incrementProducerPartitionCounter(topic, pg, partition, app, sizeBucket);

        verify(metricRegistry).counter(eq(MESSAGE_PRODUCER_PARTITION_COUNTER), eq(List.of(
                Pair.of(MESSAGE_TOPIC_NAME_TAG, topic),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, pg),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(partition)),
                Pair.of(MESSAGE_CALLING_APP_NAME_TAG, app),
                Pair.of(MESSAGE_SIZE_TAG, sizeBucket))));
        verify(counter).increment();
    }
}
