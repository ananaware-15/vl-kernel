package com.tracelink.dnp.sdk.startup.mpf;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.kafka.client.admin.TLKafkaClient;
import com.tracelink.kafka.client.admin.TLNewTopic;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.reactivex.core.Vertx;
import org.apache.kafka.clients.admin.AdminClient;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Captor;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collection;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.ENVIRONMENT_MANAGER;
import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.MESSAGE_TYPE_CONFIG_TABLE;
import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.MODULE_MESSAGING_CLUSTER_ADMIN;
import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.STARTUP_MESSAGE_TYPE_KEY;
import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.STARTUP_MESSAGE_TYPE_VALUE;
import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.STARTUP_TOPIC_NAME;
import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.STARTUP_TOPIC_PARTITIONS;
import static com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer.STARTUP_TOPIC_REPLICATION_FACTOR;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;

/**
 * Test class for MPFMetadataInitializerImpl
 * Created on 18JAN2022
 * @author jpowell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedisClientHolder.class, MPFConfigRetrieverRegistry.class, AdminClient.class,
        MPFMetadataInitializerImpl.class})
public class MPFMetadataInitializerImplTest {
    private static final ContextLogger LOGGER =
            UnitTestUtils.createUnitTestLogger(MPFMetadataInitializerImplTest.class);
    private static final String KAFKA_ERROR_THROWN = "Kafka error thrown";
    private static final String REDIS_ERROR_THROWN = "Redis error thrown";

    private static final int MAX_POLL_RETRIES = 20;
    private static final long POLL_DELAY_MS = 500;
    private static final long TIMEOUT_MS = POLL_DELAY_MS * (MAX_POLL_RETRIES + 2);

    private static Vertx vertx;

    @Mock
    private RedisClient redisClient;


    private static TLKafkaClient kafkaClient;
    private MPFMetadataInitializerImpl mpfMetadataInitializer;

    @Captor
    ArgumentCaptor<Collection<TLNewTopic>> createTopicsCaptor;

    @BeforeClass
    public static void beforeAll() throws Exception {
        vertx = Vertx.vertx();
        VertxUtils.getInstance().init(vertx);

        kafkaClient = mock(TLKafkaClient.class);
        PowerMockito.whenNew(TLKafkaClient.class).withAnyArguments().thenReturn(kafkaClient);
    }

    @Before
    public void beforeEach() throws Exception {
        redisClient = mock(RedisClient.class);
        when(redisClient.rxSetHashWithKeyValueIfNotExist(anyString(), anyString(), anyString()))
                .thenReturn(Single.just("1"));

        mockStatic(RedisClientHolder.class);
        when(RedisClientHolder.getInstance(vertx)).thenReturn(redisClient);

        mockStatic(MPFConfigRetrieverRegistry.class);
        MPFConfigRetrieverRegistry mpfConfigRetrieverRegistry = mock(MPFConfigRetrieverRegistry.class);
        when(MPFConfigRetrieverRegistry.getInstance()).thenReturn(mpfConfigRetrieverRegistry);

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        when(mpfConfigRetrieverRegistry.getTlMpfConfigRetriever()).thenReturn(mpfConfigRetriever);
        when(mpfConfigRetriever.getKafkaBootstrapServerAddress()).thenReturn(Single.just("xxx"));

        mockStatic(AdminClient.class);

        when(kafkaClient.createTopics(anyList())).thenReturn(Completable.complete());

        PowerMockito.when(AdminClient.create(ArgumentMatchers.any(Properties.class)))
                .thenReturn(mock(AdminClient.class));

        MPFMetadataInitializerImpl mpfMetadataInitializerImpl = new MPFMetadataInitializerImpl(vertx,
                ENVIRONMENT_MANAGER, MODULE_MESSAGING_CLUSTER_ADMIN, LOGGER);
        mpfMetadataInitializer = spy(mpfMetadataInitializerImpl);
    }

    @After
    public void tearDown() {
        clearInvocations(kafkaClient);
    }

    @Test
    public void createEMStartupMetadataSuccessTest() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));

        mpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(kafkaClient, times(2)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataSuccessTest_topicExists() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));

        mpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(kafkaClient, times(1)).listAllTopicNames();
        verify(kafkaClient, never()).createTopics(anyCollection());
    }

    @Test
    public void createEMStartupMetadataSuccessTest_delayedPolling() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));

        TestObserver<Void> testObserver = mpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists().test();
        testObserver.awaitTerminalEvent(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        testObserver.assertResult();

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(kafkaClient, times(4)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataFailureTest_redisFailure() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));
        when(redisClient.rxSetHashWithKeyValueIfNotExist(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new RuntimeException(REDIS_ERROR_THROWN)));

        mpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(kafkaClient, times(2)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataFailureTest_kafkaCreateFailure() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));
        when(kafkaClient.createTopics(anyCollection()))
                .thenReturn(Completable.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        mpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(kafkaClient, times(1)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataFailureTest_kafkaListFailure() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        mpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(kafkaClient, times(1)).listAllTopicNames();
        verify(kafkaClient, never()).createTopics(anyCollection());
    }

    @Test
    public void createEMStartupMetadataFailureTest_pollingExhaustRetries() {
        when(kafkaClient.listAllTopicNames()).thenReturn(Single.just(Set.of()));

        TestObserver<Void> testObserver = mpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists().test();
        testObserver.awaitTerminalEvent(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        testObserver.assertResult();

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(kafkaClient, times(MAX_POLL_RETRIES + 2)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void noCreationForNonMcaModuleTest() {
        MPFMetadataInitializerImpl mpfMetadataInitializerNonMca =
                new MPFMetadataInitializerImpl(vertx, ENVIRONMENT_MANAGER, ENVIRONMENT_MANAGER, LOGGER);

        mpfMetadataInitializerNonMca.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, never()).rxSetHashWithKeyValueIfNotExist(anyString(), anyString(), anyString());
        verify(kafkaClient, never()).listAllTopicNames();
        verify(kafkaClient, never()).createTopics(anyCollection());
    }

    private void testCreateTopicParameter(Collection<TLNewTopic> topicsSentToCreate) {
        assertEquals(topicsSentToCreate.size(), 1);
        TLNewTopic createdTopic = createTopicsCaptor.getValue().iterator().next();
        assertEquals(createdTopic.getName(), STARTUP_TOPIC_NAME);
        assertEquals(createdTopic.getNumPartitions(), STARTUP_TOPIC_PARTITIONS);
        assertEquals(createdTopic.getReplicationFactor(), STARTUP_TOPIC_REPLICATION_FACTOR);
    }
}