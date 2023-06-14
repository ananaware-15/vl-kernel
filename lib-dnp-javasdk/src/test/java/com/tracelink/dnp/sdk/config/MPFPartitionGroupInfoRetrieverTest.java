package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.junit.*;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest(RedisClientHolder.class)
public class MPFPartitionGroupInfoRetrieverTest {

    private static Vertx vertx;
    protected RedisClient redisClient;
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
        when(redisClient.rxGetHashFieldValue(eq("MESSAGE_TOPICS_TABLE"), anyString()))
                .thenReturn(Single.just(Json.encode(topicTypeDef)));
    }

    @Test
    public void mpfPartitionGroupInfoRetrieverTest() throws Exception {
        MPFPartitionGroupInfoRetriever.getInstance().init(vertx);
        MPFPartitionGroupInfoRetriever.getInstance().getConfigForMessageTopic("myTopic")
                .test().assertNoErrors();
        Map<String, PartitionGroup> myPgs = MPFPartitionGroupInfoRetriever.getInstance().getPartitionGroupsFromCache("myTopic");
        Assert.assertNotNull(myPgs.get("myPg"));
        Assert.assertNotNull(myPgs.get(DEFAULT_PARTITION_GROUP));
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
}
