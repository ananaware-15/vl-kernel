/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.util.AwsUtils;
import com.tracelink.wv.common.util.Guid;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.apache.kafka.common.Cluster;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Matchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

/**
 * Test class for MPFCustomPartitionerTest.
 * <p>
 * Created 16JUN2023
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({Cluster.class, MPFPartitionGroupInfoRetriever.class, DefaultMetricRegistry.class,
        TLRedisClientRegistry.class, AwsUtils.class, MPFConfigRetriever.class, KafkaProducer.class,
        ProducerRegistry.class, MPFMessagePipelineManagerRegistry.class, FeatureToggleClient.class,
        RedisClientHolder.class, MPFPayloadScanner.class})
public class MPFCustomPartitionerTest {

    public static final String PARTITION_GROUP_1 = "PG1";
    public static final String PARTITION_GROUP_2 = "PG2";
    private static ContextLogger contextLogger;
    private MPFCustomPartitioner mpfCustomPartitioner;
    private final String MPF_TEST_TOPIC = "mpf-test.test-topic";
    private Cluster cluster;
    private MPFPartitionGroupInfoRetriever configRetriever;
    private Map<String, PartitionGroup> partitionGroups;
    Message message;
    byte[] serializedMessage;

    String messageStr;


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFCustomPartitionerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFCustomPartitionerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        MPFTestBaseHelper.initMetricsMocks();
        MPFTestBaseHelper.initMocks(false);
        mpfCustomPartitioner = new MPFCustomPartitioner();
        contextLogger = UnitTestUtils.createUnitTestLogger(this.getClass());
        cluster = mock(Cluster.class);

        loadPartitionGroups();

        mockStatic(MPFPartitionGroupInfoRetriever.class);
        configRetriever = mock(MPFPartitionGroupInfoRetriever.class);
        when(configRetriever.getPartitionGroupsFromCache(anyString())).thenReturn(partitionGroups);
        when(MPFPartitionGroupInfoRetriever.getInstance()).thenReturn(configRetriever);

        message = MPFBaseUtil.createMockV2Message(contextLogger);
        message.setMessageProcessingId(String.format("%s-%s-%s", message.getMessageService(), "PROCESS", Guid.type1()));
        messageStr = Json.encode(message).get();
        serializedMessage = messageStr.getBytes();
    }

    @After
    public void afterEach() {

    }

    @Test
    public void testPartitionWithEmptyPgConfigProvided() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration();
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithEmptyPgConfigProvided() selected partition is {}", partition);
        assertTrue((partition >= 0 && partition < 10)
                || (partition > 19 && partition < 30)
                || (partition > 39 && partition < 50));
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), anyString());
    }

    @Test
    public void testPartitionWithDefaultGroupAndNoKey() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(DEFAULT_PARTITION_GROUP);
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithDefaultGroupAndNoKey() selected partition is {}", partition);
        assertTrue((partition >= 0 && partition < 10)
                || (partition > 19 && partition < 30)
                || (partition > 39 && partition < 50));
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), anyString());
    }

    @Test
    public void testPartitionWithNoGroupAndKey() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionKey("partitionKey");
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithNoGroupAndKey() selected partition is {}", partition);
        assertEquals(25, partition);
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), anyString());
    }

    @Test
    public void testPartitionWithDefaultGroupAndKey() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(DEFAULT_PARTITION_GROUP)
                .withPartitionKey("partitionKey");
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithDefaultGroupAndKey() selected partition is {}", partition);
        assertEquals(25, partition);
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), anyString());
    }

    @Test
    public void testPartitionWithPG1AndNoKey() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_1);
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithPG1AndNoKey() selected partition is {}", partition);
        assertTrue(partition > 9 && partition < 20);
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(PARTITION_GROUP_1), anyInt(), anyString());
    }

    @Test
    public void testPartitionWithPG1AndKey() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_1)
                .withPartitionKey("specific_partition_key");
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithPG1AndKey() selected partition is {}", partition);
        assertEquals(16, partition);
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(PARTITION_GROUP_1), anyInt(), anyString());
    }

    @Test
    public void testPartitionWithPG2AndNoKey() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_2);
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithPG2AndNoKey() selected partition is {}", partition);
        assertTrue(partition > 29 && partition < 40);
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(PARTITION_GROUP_2), anyInt(), anyString());
    }

    @Test
    public void testPartitionWithPG2AndKey() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName(PARTITION_GROUP_2)
                .withPartitionKey("123456789");
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionWithPG2AndKey() selected partition is {}", partition);
        assertEquals(36, partition);
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(PARTITION_GROUP_2), anyInt(), anyString());
    }

    @Test
    public void testPartitionConfigNotInCache() {
        when(configRetriever.getPartitionGroupsFromCache(anyString()))
                .thenThrow(new RuntimeException("Config not loaded"));
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration();
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = -1;
        boolean exceptionCaught = false;
        try {
            partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                    serializedMessage, cluster);
            fail();
        } catch (RuntimeException e) {
            exceptionCaught = true;
        }
        assertEquals(-1, partition);
        assertTrue(exceptionCaught);
        verify(configRetriever, never()).incrementProducerPartitionCounter(anyString(), anyString(), anyInt(), anyString());
    }

    @Test
    public void testPartitionConfigInvalidGroupUseDefault() {
        PartitionGroupConfiguration keyConfig = new PartitionGroupConfiguration()
                .withPartitionGroupName("Invalid");
        byte[] serializedKeyConfig = Json.encode(keyConfig).get().getBytes();
        int partition = mpfCustomPartitioner.partition(MPF_TEST_TOPIC, Json.encode(keyConfig).get(), serializedKeyConfig, messageStr,
                serializedMessage, cluster);
        contextLogger.info("testPartitionConfigInvalidGroupIgnore() selected partition is {}", partition);
        assertTrue((partition >= 0 && partition < 10)
                || (partition > 19 && partition < 30)
                || (partition > 39 && partition < 50));
        verify(configRetriever).incrementProducerPartitionCounter(eq(MPF_TEST_TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), anyString());
    }

    private void loadPartitionGroups() {
        partitionGroups = new HashMap<>();
        List<PartitionGroupRangeTypeDefinition> ranges = new ArrayList<>();
        ranges.add(new PartitionGroupRangeTypeDefinition().withStartIndex(0).withEndIndex(9));
        ranges.add(new PartitionGroupRangeTypeDefinition().withStartIndex(20).withEndIndex(29));
        ranges.add(new PartitionGroupRangeTypeDefinition().withStartIndex(40).withEndIndex(49));
        partitionGroups.put(DEFAULT_PARTITION_GROUP, new PartitionGroup().withRanges(ranges).withName(DEFAULT_PARTITION_GROUP));
        ranges = new ArrayList<>();
        ranges.add(new PartitionGroupRangeTypeDefinition().withStartIndex(10).withEndIndex(19));
        partitionGroups.put(PARTITION_GROUP_1, new PartitionGroup().withRanges(ranges).withName(PARTITION_GROUP_1));
        ranges = new ArrayList<>();
        ranges.add(new PartitionGroupRangeTypeDefinition().withStartIndex(30).withEndIndex(39));
        partitionGroups.put(PARTITION_GROUP_2, new PartitionGroup().withRanges(ranges).withName(PARTITION_GROUP_2));
    }
}

