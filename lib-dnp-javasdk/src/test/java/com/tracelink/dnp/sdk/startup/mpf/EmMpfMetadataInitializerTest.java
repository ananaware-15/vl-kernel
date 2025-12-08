package com.tracelink.dnp.sdk.startup.mpf;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.kafka.client.admin.TLKafkaClient;
import com.tracelink.kafka.client.admin.TLNewTopic;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.APP_MESSAGE_INFO_TABLE;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.EM_APP_MESSAGE_INFO_KEY;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.EM_APP_MESSAGE_INFO_VALUE;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.MODULE_MESSAGING_CLUSTER_ADMIN;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.REDIS_STARTUP_TOPIC_NAME;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.STARTUP_MESSAGE_2_TYPE_KEY;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.STARTUP_MESSAGE_2_TYPE_VALUE;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.KAFKA_STARTUP_TOPIC_NAME;
import static com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer.STARTUP_TOPIC_VALUE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TOPICS_TABLE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for EmMpfMetadataInitializer
 *
 * Created on 18JAN2022
 * @author jpowell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedisClientHolder.class, EmMpfMetadataInitializer.class, DefaultMetricRegistry.class, MPFRedisClient.class})
public class EmMpfMetadataInitializerTest {
    private static final ContextLogger LOGGER = UnitTestUtils.createUnitTestLogger(EmMpfMetadataInitializerTest.class);
    private static final String KAFKA_ERROR_THROWN = "Kafka error thrown";
    private static final String REDIS_ERROR_THROWN = "Redis error thrown";

    private static final int MAX_POLL_RETRIES = 20;
    private static final long POLL_DELAY_MS = 500;
    private static final long TIMEOUT_MS = POLL_DELAY_MS * (MAX_POLL_RETRIES + 2);

    private static Vertx vertx;

    @Mock
    private RedisClient redisClient;

    private static MPFRedisClient mpfRedisClient;
    private static TLKafkaClient kafkaClient;
    private EmMpfMetadataInitializer emMpfMetadataInitializer;

    @Captor
    ArgumentCaptor<Collection<TLNewTopic>> createTopicsCaptor;

    @BeforeClass
    public static void beforeAll() throws Exception {
        vertx = Vertx.vertx();
        VertxUtils.getInstance().init(vertx);

        kafkaClient = mock(TLKafkaClient.class);
        PowerMockito.whenNew(TLKafkaClient.class).withAnyArguments().thenReturn(kafkaClient);
        MPFTestBaseHelper.initMetricsMocks();

        mpfRedisClient = mock(MPFRedisClient.class);
        Try.run(() -> FieldUtils.writeDeclaredStaticField(MPFRedisClient.class, "INSTANCE", mpfRedisClient, true));
        //PowerMockito.whenNew(MPFRedisClient.class).withNoArguments().thenReturn(mpfRedisClient);
    }

    @Before
    public void beforeEach() throws Exception {
        redisClient = mock(RedisClient.class);
        when(redisClient.rxSetHashWithKeyValueIfNotExist(anyString(), anyString(), anyString()))
                .thenReturn(Single.just("1"));

        mockStatic(RedisClientHolder.class);
        when(RedisClientHolder.getInstance(vertx)).thenReturn(redisClient);

        MPFConfigRetriever mpfConfigRetriever = mock(MPFConfigRetriever.class);
        whenNew(MPFConfigRetriever.class).withNoArguments().thenReturn(mpfConfigRetriever);
        when(mpfConfigRetriever.getKafkaBootstrapServerAddress()).thenReturn(Single.just("xxx"));

        when(kafkaClient.createTopics(anyList())).thenReturn(Completable.complete());

        emMpfMetadataInitializer = new EmMpfMetadataInitializer(vertx,
                ENV_MANAGER_APP_NAME, MODULE_MESSAGING_CLUSTER_ADMIN, LOGGER);
    }

    @After
    public void tearDown() {
        clearInvocations(kafkaClient);
    }

    @Test
    public void createEMStartupMetadataSuccessTest() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(KAFKA_STARTUP_TOPIC_NAME)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_2_TYPE_KEY, STARTUP_MESSAGE_2_TYPE_VALUE);
        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(APP_MESSAGE_INFO_TABLE,
                EM_APP_MESSAGE_INFO_KEY, EM_APP_MESSAGE_INFO_VALUE);
        verify(redisClient).rxSetHashWithKeyValueIfNotExist(MESSAGE_TOPICS_TABLE, REDIS_STARTUP_TOPIC_NAME, STARTUP_TOPIC_VALUE);
        verify(kafkaClient, times(2)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
        verify(mpfRedisClient).init(any(Vertx.class), any(ContextLogger.class));
    }

    @Test
    public void createEMStartupMetadataSuccessTest_topicExists() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of(KAFKA_STARTUP_TOPIC_NAME)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_2_TYPE_KEY, STARTUP_MESSAGE_2_TYPE_VALUE);
        verify(kafkaClient, times(1)).listAllTopicNames();
        verify(kafkaClient, never()).createTopics(anyCollection());
    }

    @Test
    public void createEMStartupMetadataSuccessTest_delayedPolling() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(KAFKA_STARTUP_TOPIC_NAME)));

        TestObserver<Void> testObserver = emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists().test();
        testObserver.awaitTerminalEvent(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        testObserver.assertResult();

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_2_TYPE_KEY, STARTUP_MESSAGE_2_TYPE_VALUE);
        verify(kafkaClient, times(4)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataFailureTest_redisFailure() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(KAFKA_STARTUP_TOPIC_NAME)));
        when(redisClient.rxSetHashWithKeyValueIfNotExist(anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new RuntimeException(REDIS_ERROR_THROWN)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_2_TYPE_KEY, STARTUP_MESSAGE_2_TYPE_VALUE);
        // should still try APP_MESSAGE_INFO_TABLE even if MESSAGE_TYPE_CONFIG_TABLE fails
        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(APP_MESSAGE_INFO_TABLE,
                EM_APP_MESSAGE_INFO_KEY, EM_APP_MESSAGE_INFO_VALUE);
        verify(kafkaClient, times(2)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataFailureTest_kafkaCreateFailure() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of()))
                .thenReturn(Single.just(Set.of(KAFKA_STARTUP_TOPIC_NAME)));
        when(kafkaClient.createTopics(anyCollection()))
                .thenReturn(Completable.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_2_TYPE_KEY, STARTUP_MESSAGE_2_TYPE_VALUE);
        verify(kafkaClient, times(1)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataFailureTest_kafkaListFailure() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_2_TYPE_KEY, STARTUP_MESSAGE_2_TYPE_VALUE);
        verify(kafkaClient, times(1)).listAllTopicNames();
        verify(kafkaClient, never()).createTopics(anyCollection());
    }

    @Test
    public void createEMStartupMetadataFailureTest_pollingExhaustRetries() {
        when(kafkaClient.listAllTopicNames()).thenReturn(Single.just(Set.of()));

        TestObserver<Void> testObserver = emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists().test();
        testObserver.awaitTerminalEvent(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        testObserver.assertResult();

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_2_TYPE_KEY, STARTUP_MESSAGE_2_TYPE_VALUE);
        verify(kafkaClient, times(MAX_POLL_RETRIES + 2)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void noCreationForNonMcaModuleTest() {
        EmMpfMetadataInitializer emMpfMetadataInitializerNonMca =
                new EmMpfMetadataInitializer(vertx, ENV_MANAGER_APP_NAME, ENV_MANAGER_APP_NAME, LOGGER);

        emMpfMetadataInitializerNonMca.createEMStartupMPFMetadataIfNotExists()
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
        assertEquals(createdTopic.getName(), KAFKA_STARTUP_TOPIC_NAME);
    }
}