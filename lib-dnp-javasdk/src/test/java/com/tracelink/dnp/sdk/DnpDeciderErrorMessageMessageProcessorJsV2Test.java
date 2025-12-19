package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.error.TLDefaultMpfErrorHandler;
import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpDeciderErrorMessageMessageProcessorJsV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.MPFMessageJs;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImplJs;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MetricUtils;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.ApplicationCollection;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PojoSchemaUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.MAX_BACKOFF_IN_SECONDS;
import static com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2.USE_LINEAR_BACKOFF;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({PojoSchemaUtils.class, Schedulers.class, JsonSchemaManager.class,
        DnpApplicationVerticleDelegateJs.class, RedisClientHolder.class, Utils.class})
public class DnpDeciderErrorMessageMessageProcessorJsV2Test extends JsVertxTestBase {
    private static final String APP_NAME = "qe";
    private static final String MODULE_NAME = "module-qe";

    private boolean isStarted = false;

    public DnpDeciderErrorMessageMessageProcessorJsV2Test() {
        super(APP_NAME, MODULE_NAME);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        mockStatic(RedisClientHolder.class);
        when(RedisClientHolder.getInstance(any())).thenReturn(redisClient);
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.just("[mockedMessageServiceFQN]"));

        ApplicationContext applicationContext = ApplicationCollection.get(moduleContext);
        moduleContext.getConfigMap().put(MAX_BACKOFF_IN_SECONDS, "43200");
        Whitebox.setInternalState(parentVerticle, applicationContext, TLBaseVerticle.class);
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @After
    public void afterEach() {
        if (isStarted) {
            Try.run(() -> jsVerticleDelegate.onStop().blockingAwait(10, TimeUnit.SECONDS));
            isStarted = false;
            jsVerticleDelegate = null;

            ArgumentCaptor<String> warnLog = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.atLeast(1)).warn(warnLog.capture());
            List<String> warnLogs = warnLog.getAllValues();
            warnLogs.stream().filter(log -> log.startsWith("***** Stopping module1"))
                    .findFirst()
                    .ifPresentOrElse(log -> System.out.println("onFinish() successful"),
                            () -> fail("Module finish not detected"));
        }

        super.afterEach();
    }

    @Test
    public void invokeHandleMessageOnDeciderErrorMessageHandlerV2WithDefaultLogic() {
        MPFIntermediateMessageV2 message = registerMessageHandlersAndCreateDeciderV2InputMessage();
        PowerMockito.when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message.getMessage()));
        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        PowerMockito.when(mpfs3Helper.saveMPFMessageToS3(captor.capture(), anyString()))
                .thenReturn(Single.just(""));

        message.getMessage().setMessageError(new MessageError().withErrorMessage("Error occurred")
                .withErrorCode("400").withErrorArg("key1", "val1").withIsRetryableError(true));
        List<TLMessageProcessor> processors = jsVerticleDelegate.errorMessageProcessors.stream()
                .filter(p -> p instanceof DnpDeciderErrorMessageMessageProcessorJsV2
                        && ((DnpDeciderErrorMessageMessageProcessorJsV2) p).getMessageService().equals("applicationId:name:messagePipelineId:errorMessageServiceType"))
                .collect(Collectors.toList());
        assertThat(processors.size(), is(greaterThan(0)));
        DnpDeciderErrorMessageMessageProcessorJsV2 processor = spy((DnpDeciderErrorMessageMessageProcessorJsV2) processors.get(0));
        String expectedProcessMessageTimerName = moduleContext.getModuleName() + ".js." + "handlers.deciderErrorMessageHandlerV2";
        message.getMessage().setTotalMessageSize(1024L * 10241L);
        String expectedBucket = "10.0 MB - 100.0 MB";

        processor.processMessage(message, mpfs3Helper)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(CollectionUtils::isNotEmpty)
                .assertValue(list -> ((Message) list.get(0)).getPayload().contains("\"timerName\":\"timerName_"))
                .assertValue(list -> ((Message) list.get(0)).getMessageType().equals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6));
        verify(processor, times(1)).useDefaultRetry(any(DnpContextJs.class), any(MPFMessageJs.class), any(SingleMessage.class), any(TLDefaultMpfErrorHandler.class));
        verify(processor, times(1)).calculateWaitIntervalSecs(any(DnpContextJs.class), any(MPFMessageJs.class), anyInt(), anyLong());
        verify(processor, times(1)).preProcessErrorMessage(any(DnpContextJs.class), any(MPFMessageJs.class));
        verify(processor, times(1)).createTimerName(any(DnpContextJs.class), any(MPFMessageJs.class));
        verify(mpfs3Helper, times(1)).copyPresignedUrlsToMPFS3Location(anyList(),
                anyMap(), anyString(), any(Message.class), any(ContextLogger.class));
        verify(mpfs3Helper, times(1)).generatePresignedUrlsFromMPFS3Location(anyList(),
                anyMap(), anyString(), anyBoolean());

        assertEquals(1, DefaultMetricRegistry.instance(moduleContext)
                .timer(expectedProcessMessageTimerName, MetricUtils.HANDLE_MESSAGE_SUCCESS_TIMER,
                        Pair.of(MetricUtils.MESSAGE_SIZE_TAG, expectedBucket)).count(), 0.0);
    }

    @Test
    public void invokeCustomErrorHandlerOverrideFunctionsSuccess() {
        MPFIntermediateMessageV2 message = registerMessageHandlersAndCreateDeciderV2InputMessage();
        message.setContext(dnpContextJs);

        List<TLMessageProcessor> processors = jsVerticleDelegate.errorMessageProcessors.stream()
                .filter(p -> p instanceof DnpDeciderErrorMessageMessageProcessorJsV2
                        && ((DnpDeciderErrorMessageMessageProcessorJsV2) p).getMessageService().equals("applicationId:name:messagePipelineId:errorMessageServiceType"))
                .collect(Collectors.toList());
        assertThat(processors.size(), is(greaterThan(0)));
        DnpDeciderErrorMessageMessageProcessorJsV2 processor = (DnpDeciderErrorMessageMessageProcessorJsV2) processors.get(0);

        processor.calculateWaitIntervalSecs(dnpContextJs, new SingleMessageImplJs(message, message.getDecodedPayload()), 1, 150)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(val -> val.get() == 150);

        // Test Exponential backoff
        processor.calculateWaitIntervalSecs(dnpContextJs, new SingleMessageImplJs(message, message.getDecodedPayload()), 5, 150)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(val -> val.get() == 2400);

        // Test DefaultMaxBackoff
        processor.calculateWaitIntervalSecs(dnpContextJs, new SingleMessageImplJs(message, message.getDecodedPayload()), 5, 50000)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(val -> val.get() == 43200);

        // Test Linear backoff
        moduleContext.getConfigMap().put(USE_LINEAR_BACKOFF, true);
        processor.calculateWaitIntervalSecs(dnpContextJs, new SingleMessageImplJs(message, message.getDecodedPayload()), 5, 150)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(val -> val.get() == 1500);

        // Test DefaultMaxBackoff linear
        moduleContext.getConfigMap().put(USE_LINEAR_BACKOFF, true);
        processor.calculateWaitIntervalSecs(dnpContextJs, new SingleMessageImplJs(message, message.getDecodedPayload()), 5, 50000)
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(val -> val.get() == 43200);

        String expectedTimerName = "timerName_" + message.getMessage().getMessageType().replaceAll(":", "_");
        processor.createTimerName(dnpContextJs, new SingleMessageImplJs(message, message.getDecodedPayload()))
                .doOnError(err -> fail(err.getMessage()))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(val -> val.get().equals(expectedTimerName));
    }

    private MPFIntermediateMessageV2 registerMessageHandlersAndCreateDeciderV2InputMessage() {
        registerMessageHandlersForTest();

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());
        MPFIntermediateMessageV2 message = new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger));
        message.setContextReqs(createMPFContextReqsCarrier());
        message.getMessage().setPayload("{\n" +
                "  \"id\": \"test-ID\",\n" +
                "  \"name\": \"test-name\",\n" +
                "  \"data\": {\n" +
                "    \"currentRetryCount\": 3,\n" +
                "    \"messageProcessingId\": \"123456789\",\n" +
                "    \"initiatingMessageType\": \"app-name:decider:v1\",\n" +
                "    \"initiatingMessageService\": \"app-name:decider-service:v1\",\n" +
                "    \"contextVariables\": [],\n" +
                "    \"errorArgs\": [],\n" +
                "    \"initiatingPayload\": \"{\\\"id\\\":\\\"test-ID\\\",\\\"name\\\":\\\"test-name\\\"}\"\n" +
                "  }\n" +
                "}\n");
        message.getMessage().setRetrialConfiguration(new MessageRetrialConfiguration().withParkBackOffInSeconds(12345L).withMaxRetryCount(4));
        Map<String, String> contextVariables = new HashMap<>();
        contextVariables.put("var1", "val1");
        message.getMessage().setContextVariables(contextVariables);
        return message;
    }

    private void registerMessageHandlersForTest() {
        mockStatic(PojoSchemaUtils.class);
        when(PojoSchemaUtils.getFullClassName(MPFBaseUtil.PAYLOAD_SCHEMA_NAME)).thenReturn(MPFBaseUtil.MessagePayload.class.getName());

        TLAppScanner appScanner = new TLAppScanner(moduleContext, contextLogger, null, "");
        appScanner.performScan()
                .map(result -> result.withEventHandlers(Lists.newArrayList()))
                .flatMapCompletable(results -> jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, results))
                .test()
                .awaitCount(1)
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private MPFContextReqsCarrier createMPFContextReqsCarrier() {
        MPFContextReqsCarrier carrierMock = Mockito.mock(MPFContextReqsCarrier.class);
        when(carrierMock.getVaultKeyLoader()).thenReturn(jsVerticleDelegate.parent.getVaultKeyLoader());
        when(carrierMock.getCoordinator()).thenReturn(jsVerticleDelegate.parent.getApplicationCoordinator());
        when(carrierMock.getPolicyVerifier()).thenReturn(jsVerticleDelegate.parent.getPolicyVerifier());
        return carrierMock;
    }
}
