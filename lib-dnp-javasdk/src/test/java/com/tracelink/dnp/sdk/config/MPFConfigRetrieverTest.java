package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFInternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.AppMessageInfo;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessageservicesresponsev1.MessageService;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev1.MessageTopic;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLSystemUtils;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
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

import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.APP_MESSAGE_INFO_TABLE;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.BOOTSTRAP_SERVER_ADDRESS;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.KAFKA_INFO;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.MESSAGE_SERVICE_CONFIG_TABLE;
import static com.tracelink.dnp.sdk.config.MPFConfigRetriever.MESSAGE_TOPIC_CONFIG_TABLE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_CONFIG_TABLE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Schedulers.class, DefaultMetricRegistry.class, RedisClientHolder.class, MPFConfigRetriever.class,
        TLSystemUtils.class})
public class MPFConfigRetrieverTest {

    private static MPFConfigRetriever mpfConfigRetriever;
    private static RedisClient redisClient;
    private static Vertx vertx;


    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFConfigRetrieverTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MPFTestBaseHelper.initMetricsMocks();

        mockStatic(RedisClientHolder.class);
        redisClient = mock(RedisClient.class);
        when(RedisClientHolder.getInstance(any())).thenReturn(redisClient);
        vertx = mock(Vertx.class);
        mpfConfigRetriever = MPFConfigRetriever.getInstance();
        mpfConfigRetriever.init(vertx);
    }

    @AfterClass
    public static void afterClass() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFConfigRetrieverTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        mockStatic(TLSystemUtils.class);
        when(TLSystemUtils.getSystemEnvKafkaClusterName())
                .thenReturn(TLSystemUtils.LOCALHOST)
                .thenReturn("clustername");
    }

    @Test
    public void getConfigForMessageTypeTest() {
        MessageType messageType = MPFBaseUtil.getFactMessageType();
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(FACT_MESSAGE_TYPE)))
                .thenReturn(Single.just(Json.encode(messageType).get()));
        mpfConfigRetriever.getConfigForMessageType(FACT_MESSAGE_TYPE)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> messageType.getMessageTypeFqn().equals(val.getMessageTypeFqn()));

        mpfConfigRetriever.getConfigForMessageType(FACT_MESSAGE_TYPE)
                .test().awaitCount(1).assertNoErrors();

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(FACT_MESSAGE_TYPE));
    }

    @Test
    public void getConfigForMessageTypeNotFoundTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(DECIDER_MESSAGE_TYPE)))
                .thenReturn(Single.error(new KeyNotFoundException()));
        mpfConfigRetriever.getConfigForMessageType(DECIDER_MESSAGE_TYPE)
                .test().awaitCount(1).assertError(MPFBadRequestException.class);
        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(DECIDER_MESSAGE_TYPE));
    }

    @Test
    public void getConfigForMessageTypeExceptionTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_TYPE)))
                .thenReturn(Single.error(new Exception()));
        mpfConfigRetriever.getConfigForMessageType(ACTIVITY_MESSAGE_TYPE)
                .test().awaitCount(1).assertError(MPFInternalServerErrorException.class);
        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TYPE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_TYPE));
    }

    @Test
    public void getConfigForMessageServiceTest() {
        MessageService messageService = MPFBaseUtil.getFactMessageService();
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(FACT_MESSAGE_SERVICE)))
                .thenReturn(Single.just(Json.encode(messageService).get()));
        mpfConfigRetriever.getConfigForMessageService(FACT_MESSAGE_SERVICE)
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> messageService.getMessageServiceFqn().equals(val.getMessageServiceFqn()));

        mpfConfigRetriever.getConfigForMessageService(FACT_MESSAGE_SERVICE)
                .test().awaitCount(1).assertNoErrors();

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(FACT_MESSAGE_SERVICE));
    }

    @Test
    public void getConfigForMessageServiceNotFoundTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(DECIDER_MESSAGE_SERVICE)))
                .thenReturn(Single.error(new KeyNotFoundException()));
        mpfConfigRetriever.getConfigForMessageService(DECIDER_MESSAGE_SERVICE)
                .test().awaitCount(1)
                .assertError(MPFBadRequestException.class);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(DECIDER_MESSAGE_SERVICE));
    }

    @Test
    public void getConfigForMessageServiceExceptionTest() {
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_SERVICE)))
                .thenReturn(Single.error(new Exception()));
        mpfConfigRetriever.getConfigForMessageService(ACTIVITY_MESSAGE_SERVICE)
                .test().awaitCount(1)
                .assertError(MPFInternalServerErrorException.class);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_SERVICE_CONFIG_TABLE), eq(ACTIVITY_MESSAGE_SERVICE));
    }

    @Test
    public void getConfigForMessageTopicTest() {
        MessageTopic messageTopic = new MessageTopic().withMessageTopicFqn("mpf-test:default-topic");
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TOPIC_CONFIG_TABLE), eq(messageTopic.getMessageTopicFqn())))
                .thenReturn(Single.just(Json.encode(messageTopic).get()));
        mpfConfigRetriever.getConfigForMessageTopic(messageTopic.getMessageTopicFqn())
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> messageTopic.getMessageTopicFqn().equals(val.getMessageTopicFqn()));

        mpfConfigRetriever.getConfigForMessageTopic(messageTopic.getMessageTopicFqn())
                .test().awaitCount(1).assertNoErrors();

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TOPIC_CONFIG_TABLE), eq(messageTopic.getMessageTopicFqn()));
    }

    @Test
    public void getConfigForMessageTopicNotFoundTest() {
        MessageTopic messageTopic = new MessageTopic().withMessageTopicFqn("mpf-test:default-topic-2");
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TOPIC_CONFIG_TABLE), eq(messageTopic.getMessageTopicFqn())))
                .thenReturn(Single.error(new KeyNotFoundException()));
        mpfConfigRetriever.getConfigForMessageTopic(messageTopic.getMessageTopicFqn())
                .test().awaitCount(1)
                .assertError(MPFBadRequestException.class);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TOPIC_CONFIG_TABLE), eq(messageTopic.getMessageTopicFqn()));
    }

    @Test
    public void getConfigForMessageTopicExceptionTest() {
        MessageTopic messageTopic = new MessageTopic().withMessageTopicFqn("mpf-test:default-topic-3");
        when(redisClient.rxGetHashFieldValue(eq(MESSAGE_TOPIC_CONFIG_TABLE), eq(messageTopic.getMessageTopicFqn())))
                .thenReturn(Single.error(new Exception()));
        mpfConfigRetriever.getConfigForMessageTopic(messageTopic.getMessageTopicFqn())
                .test().awaitCount(1)
                .assertError(MPFInternalServerErrorException.class);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(MESSAGE_TOPIC_CONFIG_TABLE), eq(messageTopic.getMessageTopicFqn()));
    }

    @Test
    public void getConfigForAppMesssageInfoTest() {
        AppMessageInfo appMessageInfo = MPFBaseUtil.getMockAppMessageInfo();
        appMessageInfo.setApplicationName(appMessageInfo.getApplicationName() + "-1");
        when(redisClient.rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName())))
                .thenReturn(Single.just(Json.encode(appMessageInfo).get()));
        mpfConfigRetriever.getConfigForAppMesssageInfo(appMessageInfo.getApplicationName())
                .test().awaitCount(1).assertNoErrors()
                .assertValue(val -> appMessageInfo.getApplicationName().equals(val.getApplicationName()));

        mpfConfigRetriever.getConfigForAppMesssageInfo(appMessageInfo.getApplicationName())
                .test().awaitCount(1).assertNoErrors();

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName()));
    }

    @Test
    public void getConfigForAppMesssageInfoExceptionTest() {
        AppMessageInfo appMessageInfo = MPFBaseUtil.getMockAppMessageInfo();
        appMessageInfo.setApplicationName(appMessageInfo.getApplicationName() + "-3");
        when(redisClient.rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName())))
                .thenReturn(Single.error(new Exception()));
        mpfConfigRetriever.getConfigForAppMesssageInfo(appMessageInfo.getApplicationName())
                .test().awaitCount(1)
                .assertEmpty();

        verify(redisClient, atLeastOnce())
                .rxGetHashFieldValue(eq(APP_MESSAGE_INFO_TABLE), eq(appMessageInfo.getApplicationName()));
    }

    @Test
    public void getKafkaBootstrapServerAddressTest() {
        String addr = "localhost:9092";
        when(redisClient.rxGetHashFieldValue(eq(KAFKA_INFO), eq(BOOTSTRAP_SERVER_ADDRESS)))
                .thenReturn(Single.just(addr));

        mpfConfigRetriever.getKafkaBootstrapServerAddress()
                .test().awaitCount(1).assertNoErrors()
                .assertValue(TLSystemUtils.LOCALHOST);

        verify(redisClient, never())
                .rxGetHashFieldValue(eq(KAFKA_INFO), eq(BOOTSTRAP_SERVER_ADDRESS));

        mpfConfigRetriever.getKafkaBootstrapServerAddress()
                .test().awaitCount(1).assertNoErrors()
                .assertValue(addr::equals);

        verify(redisClient, times(1))
                .rxGetHashFieldValue(eq(KAFKA_INFO), eq(BOOTSTRAP_SERVER_ADDRESS));
    }
}
