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
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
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
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;
import static org.junit.Assert.assertEquals;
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

/**
 * Test class for EmMpfMetadataInitializer
 *
 * Created on 18JAN2022
 * @author jpowell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({RedisClientHolder.class, MPFConfigRetrieverRegistry.class, EmMpfMetadataInitializer.class})
public class EmMpfMetadataInitializerTest {
    private static final ContextLogger LOGGER = UnitTestUtils.createUnitTestLogger(EmMpfMetadataInitializerTest.class);
    private static final String KAFKA_ERROR_THROWN = "Kafka error thrown";
    private static final String REDIS_ERROR_THROWN = "Redis error thrown";

    private static final int MAX_POLL_RETRIES = 20;
    private static final long POLL_DELAY_MS = 500;
    private static final long TIMEOUT_MS = POLL_DELAY_MS * (MAX_POLL_RETRIES + 2);
    private static final String MODULE_MESSAGING_CLUSTER_ADMIN = "module-messaging-cluster-admin";
    private static final String STARTUP_TOPIC_NAME = "environment-manager.runtime-startup-complete";
    private static final String STARTUP_MESSAGE_TYPE_KEY = "environment-manager:msg-runtime-startup-complete:v1";
    private static final String STARTUP_MESSAGE_TYPE_VALUE = new JsonObject()
            .put("messageTypeFqn", "environment-manager:msg-runtime-startup-complete:v1")
            .put("applicationName", "environment-manager")
            .put("messageTypeVersion", 1)
            .put("objectTypeId", "5b88ac88-b8d7-4edb-a21a-18d35baa7ea4")
            .put("payloadSchemaName", "environment-manager:runtimeDeploymentDefinition:v1.json")
            .put("defaultTopicFqn", "environment-manager:runtime-startup-complete")
            .put("readAccess", "public")
            .put("writeAccess", "public")
            .put("isDeleted", false).toString();

    private static final String APP_MESSAGE_INFO_TABLE = "APP_MESSAGE_INFO_TABLE";
    private static final String EM_APP_MESSAGE_INFO_KEY = "environment-manager";
    private static final String EM_APP_MESSAGE_INFO_VALUE = new JsonObject()
            .put("applicationName", "environment-manager")
            .put("messagePipelineList", new JsonArray(List.of(
                    new JsonObject()
                            .put("messagePipelineName", "environment-manager:environment-manager-messagePipeline")
                            .put("topicsToPoll", new JsonArray(List.of(
                                    "environment-manager:runtime-startup-complete",
                                    "environment-manager:em-default-messageTopic",
                                    "environment-manager:rebuildTopic",
                                    "environment-manager:ccm-default-messageTopic",
                                    "environment-manager:updated-deploymentInformation"
                            )))
                            .put("numberOfConsumers", 1)
                            .put("consumerPollIntervalMs", 5000)
                            .put("consumerMaxPollRecords", 10)
                            .put("maxMessageProcessingTimeInMins", 2)
                            .put("isDeleted", false)
            )))
            .put("deadLetterQueue", "environment-manager:dead-letter-topic")
            .put("provider", "tracelink")
            .put("applicationType", "System").toString();

    private static Vertx vertx;

    @Mock
    private RedisClient redisClient;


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
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(APP_MESSAGE_INFO_TABLE,
                EM_APP_MESSAGE_INFO_KEY, EM_APP_MESSAGE_INFO_VALUE);
        verify(kafkaClient, times(2)).listAllTopicNames();
        verify(kafkaClient, times(1)).createTopics(createTopicsCaptor.capture());
        testCreateTopicParameter(createTopicsCaptor.getValue());
    }

    @Test
    public void createEMStartupMetadataSuccessTest_topicExists() {
        when(kafkaClient.listAllTopicNames())
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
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

        TestObserver<Void> testObserver = emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists().test();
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

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
                .test()
                .assertResult()
                .awaitCount(1);

        verify(redisClient, times(1)).rxSetHashWithKeyValueIfNotExist(MESSAGE_TYPE_CONFIG_TABLE,
                STARTUP_MESSAGE_TYPE_KEY, STARTUP_MESSAGE_TYPE_VALUE);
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
                .thenReturn(Single.just(Set.of(STARTUP_TOPIC_NAME)));
        when(kafkaClient.createTopics(anyCollection()))
                .thenReturn(Completable.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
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

        emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists()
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

        TestObserver<Void> testObserver = emMpfMetadataInitializer.createEMStartupMPFMetadataIfNotExists().test();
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
        assertEquals(createdTopic.getName(), STARTUP_TOPIC_NAME);
    }
}