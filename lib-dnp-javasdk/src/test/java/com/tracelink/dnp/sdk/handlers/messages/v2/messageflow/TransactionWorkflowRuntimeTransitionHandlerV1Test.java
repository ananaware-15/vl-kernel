package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.WorkflowUtils;
import com.tracelink.dnp.adminutils.workflow.SubWorkflowData;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.adminutils.workflow.TransitionPostActionStatus;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.MessageHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InvalidTransitionConditionsException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.exceptions.SchemaValidationException;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.networkadministration.readnetworknoderesponsev1.Data;
import com.tracelink.dnp.pojos.networkadministration.readnetworknoderesponsev1.NetworkAdministrationReadNetworkNodeResponseV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseMessageProcessorV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper.SingleMessageImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;

import io.micrometer.core.instrument.DistributionSummary;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestCharged;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE;
import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.INVALID_TRANSITION;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.MULTIPLE_STARTING_STATES;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.TRANSACTION_START_TIME_VALIDATION;
import static com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeTransitionHandlerV1.B2B_TRANSACTION;
import static com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TransactionWorkflowRuntimeTransitionHandlerV1.SENDER_NETWORK_NODE_ID;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Created by jlamendola on 08Feb2023
 */
@PrepareForTest({JsonSchemaManager.class, MPFS3Helper.class, DnpBaseMessageProcessorV2.class, MessageUtils.class,
        WorldviewWorkflowHelper.class})
@RunWith(PowerMockRunner.class)
public class TransactionWorkflowRuntimeTransitionHandlerV1Test extends MPFTestBaseHelper {
    public static final String TRANSACTION_ID = "tracelink_twf/00/objectType=appName:objectType"
            + "/id=00000000-0000-0000-0000-000000000000";
    private TransactionWorkflowRuntimeTransitionHandlerV1 handler;
    private MPFIntermediateMessageV2 mpfIntermediateMessage;
    private TLJsonObject transformablePayload;
    private TLJsonObject subWorkflowTransformablePayload;
    private DnpContextRx context = mock(DnpContextRx.class);
    private EventClientRx events = mock(EventClientRx.class);
    private final Headers headers = mock(Headers.class);
    private final MessageHeaders messageHeaders = mock(MessageHeaders.class);
    private final S3ClientRx s3ClientRx = mock(S3ClientRx.class);
    private final TLS3ClientRxImpl tls3ClientRx = mock(TLS3ClientRxImpl.class);
    private final MemcachedClientRx memcache = mock(MemcachedClientRx.class);
    private final ElasticsearchClientRxImpl elasticSearchClientRx = mock(ElasticsearchClientRxImpl.class);
    private final String DEFAULT_OBJECT_TYPE = "appname:objectType";
    private static MetricClient metrics;
    private static DistributionSummary summary;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TransactionWorkflowRuntimeTransitionHandlerV1Test.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TransactionWorkflowRuntimeTransitionHandlerV1Test.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
    }

    public void init() {
        super.init();
        context = mock(DnpContextRx.class);
        handler = new TransactionWorkflowRuntimeTransitionHandlerV1();
        ContextLogger logger = mock(ContextLogger.class);
        when(context.log()).thenReturn(logger);
        when(context.headers()).thenReturn(headers);
        when(context.headers().message()).thenReturn(messageHeaders);
        when(messageHeaders.contextualOwner()).thenReturn("CONTEXTUAL_OWNER");
        when(context.worldview()).thenReturn(mock(WorldviewClientRx.class));
        when(context.worldview().s3()).thenReturn(s3ClientRx);
        when(context.worldview().tls3()).thenReturn(tls3ClientRx);
        when(context.worldview().memcached()).thenReturn(memcache);
        events = mock(EventClientRx.class);
        when(context.transport()).thenReturn(mock(TransportClientRx.class));
        when(context.transport().events()).thenReturn(events);

        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(mockWriteResult()));

        MetricClient metric = spy(MetricClient.class);
        when(context.metric()).thenReturn(metric);
        Counter counter = mock(Counter.class);
        when(context.metric().counter(any(), any(), anyList())).thenReturn(counter);
        summary = mock(DistributionSummary.class);
        when(context.metric().summary(any(), any(), anyList())).thenReturn(summary);

        PowerMockito.mockStatic(WorldviewWorkflowHelper.class);
        when(WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(any(), any(), any(), anyBoolean()))
                .thenReturn(Single.just(Triple.of("", "wfVersion", "ownerId")));
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState)));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, false, false, false));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any())).thenReturn(Completable.complete());
        when(WorldviewWorkflowHelper.executeConditionJavaScript(anyString(), any(), any(),
                any(), any(), any())).thenReturn(Completable.complete());
        when(WorldviewWorkflowHelper.buildTransactionObjectKeyRelative(any(), any())).thenReturn(TRANSACTION_ID);
        when(WorldviewWorkflowHelper.getObjectTypeFromJson(any(), any())).thenReturn("appname:objectType");
        when(WorldviewWorkflowHelper.getElasticSearchJson(any(), any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.getInvalidTransitionError(any(), any(), any() ,any(), any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.getKeyRelativeFromTransaction(any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.generateTransactionS3Id(any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.getInvalidTransitionError(any(), any(), any(), any(), any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.findPerformedTransition(any(), any(), any(), any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.convertGuidToS3Identifier(any(), any())).thenCallRealMethod();
        when(WorldviewWorkflowHelper.updateTransactionInS3WithUpdatedDataVersion(any(), any(), any()))
                .thenReturn(Single.just(mockWriteResult()));
        when(WorldviewWorkflowHelper.handleIdempotencyCheck(any(), any(), any(), any(), any())).thenReturn(Single.just(
                new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST)));
        when(WorldviewWorkflowHelper.buildKeyRelativeWithUuid(any(), any(), anyBoolean()))
                .thenReturn("tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000-uuid");

        //Power mockito gets mad when you don't try or throw exception and this method is used in other mpf stuff
        // so throwing was less of an option (oh well)
        try {
            PowerMockito.when(WorldviewWorkflowHelper.class, "getMessageSentForBstpaString", any(), any())
                    .thenCallRealMethod();
            PowerMockito.when(WorldviewWorkflowHelper.class, "findBaseStateTransition", any(), any(), any(), any())
                    .thenCallRealMethod();
            PowerMockito.when(WorldviewWorkflowHelper.class, "findSubStateTransition", any(), any(), any(), any(), any())
                    .thenCallRealMethod();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        Message message = new Message()
                .withMessageProcessingId("mockProcessingId")
                .withS3MessageKey("S3PathToFile")
                .withTransactionObjectId(TRANSACTION_ID)
                .withPayloadSchemaName(DEFAULT_OBJECT_TYPE + ":v1.json");
        mpfIntermediateMessage = new MPFIntermediateMessageV2(message, contextReqs);
        transformablePayload = new TLJsonObject();
        transformablePayload.put(JsonAttributes.SCHEMA_ID, "testSchema");
        transformablePayload.put(JsonAttributes.OBJECT_TYPE, DEFAULT_OBJECT_TYPE);
        transformablePayload.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        transformablePayload.put(JsonAttributes.DATA_VERSION, 11);
        transformablePayload.put(JsonAttributes.ID, StringUtils.join(new String[]{"STATIC", TRANSACTION_ID}, "#"));
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        transformablePayload.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        transformablePayload.put(JsonAttributes.DATA, new TLJsonObject());
        transformablePayload.getJsonObject(JsonAttributes.DATA).put("title","imatitle");

        subWorkflowTransformablePayload = new TLJsonObject();
        subWorkflowTransformablePayload.put(JsonAttributes.SCHEMA_ID, "testSchema");
        subWorkflowTransformablePayload.put(JsonAttributes.OBJECT_TYPE, DEFAULT_OBJECT_TYPE);
        subWorkflowTransformablePayload.put(JsonAttributes.SCHEMA_ID, DEFAULT_OBJECT_TYPE);
        subWorkflowTransformablePayload.put(JsonAttributes.ID, "00000000-0000-0000-0000-000000000000");
        subWorkflowTransformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "Dev");
        subWorkflowTransformablePayload.put(JsonAttributes.WORKFLOW_SUB_STATE, "DevTesting");
        subWorkflowTransformablePayload.put(JsonAttributes.TRANSACTION_DETAILS, new TLJsonObject());
        subWorkflowTransformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.SUBMITTED.value());
        subWorkflowTransformablePayload.put(JsonAttributes.DATA, new TLJsonObject());
        subWorkflowTransformablePayload.getJsonObject(JsonAttributes.DATA).put("title","imatitle");

        JsonObject data = new JsonObject();
        data.put("ExistingAttribute", "AnotherAttribute");
        JsonObject existing = new JsonObject();
        existing.put(JsonAttributes.ID, "STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000");
        existing.put(JsonAttributes.DATA, data);
        existing.put(JsonAttributes.WORKFLOW_BASE_STATE, "whatever");
        existing.put(JsonAttributes.TRANSACTION_DETAILS, new JsonObject());
        existing.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).put(JsonAttributes.PROCESS_STATUS,
                TransactionProcessStatus.ACTIVE.value());
        transformablePayload.put(JsonAttributes.DATA_VERSION, 13);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
        when(s3ClientRx.getModeledObject(any(), any(), any()))
                .thenReturn(Maybe.just(transformablePayload));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any())).thenReturn(Single.just(mockWriteResult()));
        when(events.send(any(), any(), any(), eq(NetworkAdministrationReadNetworkNodeResponseV1.class)))
                .thenReturn(Single.just(new NetworkAdministrationReadNetworkNodeResponseV1()
                        .withId("networkNodeId")
                        .withData(new Data()
                                .withRootNetworkNodeId("partnerCompany"))));
        when(memcache.get(anyString())).thenReturn(Maybe.empty());
        when(memcache.set(anyString(), anyInt(), anyString())).thenReturn(Single.just(true));
    }

    public TLS3WriteResultImp mockWriteResult() {
        List<WriteResultEntry> mockEntries = new ArrayList<>();
        mockEntries.add(new TLS3WriteResultEntryImpl("some-id", "success", "1"));
        return new TLS3WriteResultImp(mockEntries);
    }

    @After
    public void clean() {

    }

    @Test
    public void testBasicTransitionNoBstpa() {
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBasicTransitionNoBstpa_emptySubWorkflow() {
        initMocksForEmptySubWorkflow("next");
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBasicTransitionWithStartTimeTransactionDuration() {
        initMocksForEmptySubWorkflow("next");
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        JsonObject expectedDetails = transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).copy();
        expectedDetails.put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli())
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails);
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any());
    }

    @Test
    public void testNewTransitionWithStartTimeTransactionDuration() {
        initMocksForEmptySubWorkflow("next");
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        JsonObject expectedDetails = transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).copy();
        expectedDetails.put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli())
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails);
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any());
    }

    @Test
    public void testSubmittedTransactionFromDoneProcessStatus() {
        initMocksForEmptySubWorkflow("next");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 10000L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 200L)
                .put(JsonAttributes.IS_RESPONSE_SENT, Boolean.TRUE);
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        JsonObject expectedDetails = transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).copy();
        expectedDetails.put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli())
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails);
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)))
                .assertValue(response -> TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME) != 10000L)
                .assertValue(response -> Boolean.TRUE.equals(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getBoolean(JsonAttributes.IS_RESPONSE_SENT)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any());
    }

    @Test
    public void testTransactionProcessingTimeNotSupportedAndFailedWhileUpdateIntoS3() {
        initMocksForEmptySubWorkflow("next");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, 10000L)
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 200L);
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        JsonObject expectedDetails = transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS).copy();
        expectedDetails.put(JsonAttributes.TRANSACTION_PROCESSING_START_TIME, Instant.now().toEpochMilli())
                .put(JsonAttributes.TRANSACTION_PROCESSING_DURATION, 100L)
                .put(JsonAttributes.PROCESS_STATUS, TransactionProcessStatus.ACTIVE);
        when(WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any()))
                .thenReturn(expectedDetails);
        when(WorldviewWorkflowHelper.removeTransactionProcessingFieldsUpdateIntoS3(any(), any(), any(), anyString(), anyBoolean()))
                .thenReturn(Single.just(mockWriteResult()));
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new SchemaValidationException("validation-failed " + TRANSACTION_START_TIME_VALIDATION)));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_DURATION)))
                .assertValue(response -> Objects.nonNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getLong(JsonAttributes.TRANSACTION_PROCESSING_START_TIME)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.calculateTransactionProcessingTime(any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.removeTransactionProcessingFieldsUpdateIntoS3(any(), any(), any(), anyString(), anyBoolean());
    }


    @Test
    @DisplayName("Basic transition no bstpa workflow testcase when optimisticLocking exception, It should rewrite with increate dataVersion")
    public void testBasicTransitionNoBstpa_emptySubWorkflowOptimisticLockReWrite() {
        initMocksForEmptySubWorkflow("next");
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new OptimisticLockingException("Exception occurred during write into S3")))
                .thenReturn(Single.just(mockWriteResult()));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    @DisplayName("Basic transition no bstpa workflow testcase when SchemaValidation exception, It should return the exception")
    public void testBasicTransitionNoBstpa_emptySubWorkflowSchemaValidationError() {
        initMocksForEmptySubWorkflow("next");
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new RetryableException("Exception occurred during write into S3")));
        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err instanceof RetryableException && err.getMessage().contains("Exception occurred during write into S3"));
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testBeginTransition() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        mpfIntermediateMessage.getMessage().setMessageProcessingId("test-workflow:automaticWorkflows-PROCESS-95e44fbc-484f-11f1-86b2-4dd15f520079");
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.error(new BadRequestException(INVALID_TRANSITION  + "from [something] to [something else]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> response.getRequestList().getFirst().getMessageOptions().getMpfS3TagFile().isShouldAppendTag())
                .assertValue(response -> response.getRequestList().getFirst().getMessageOptions().getMpfS3TagFile().getS3Key()
                        .equals("tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000-uuid"))
                .assertValue(response -> response.getRequestList().getFirst().getMessageOptions().getMpfS3TagFile().getS3TypeEnum().
                        equals(S3TypeEnum.STATIC))
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testVerifyIdempotencyIfSameMessageKeyIsReplyAgain() {
        when(WorldviewWorkflowHelper.handleIdempotencyCheck(any(), any(), any(), any(), any())).thenReturn(Single.just(
                new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE)));
        SingleMessageImpl<TLJsonObject> payload = spy(new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload));
        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response ->
                        TLDeciderReturnV2.ActionType.IGNORE_DUPLICATE.equals(response.getActionType()));
    }

    @Test
    public void testBeginTransition_emptySubWorkflow() {
        initMocksForEmptySubWorkflow("next");
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.error(new BadRequestException(INVALID_TRANSITION)));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBasicTransitionMultipleStatesSuccess() {
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any())).thenReturn(
                Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));

        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(3));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBasicTransitionMultipleStatesSuccess_emptySubWorkflow() {
        initMocksForEmptySubWorkflow("next");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any())).thenReturn(
                Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION)),
                Completable.error(new BadRequestException(INVALID_TRANSITION)));

        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> Objects.nonNull(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(3));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBeginTransitionMultipleStatesSuccess_withDefault_noStateSpecified() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.putNull(JsonAttributes.WORKFLOW_BASE_STATE);
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad, nextStateOther)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        when(WorldviewWorkflowHelper.getDefaultStartingBaseAndSubState(any(), anyString(), anyString(), any()))
                .thenReturn(Single.just(new WorkflowUtils.WorkflowState(nextStateOther.getBaseState(), null, nextStateOther.getBaseStateDisplayName(), null)));

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "otherNext", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBeginTransitionMultipleStatesSuccess_withDefault_noStateSpecified_emptySubWorkflow() {
        initMocksForEmptySubWorkflow("next");
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.putNull(JsonAttributes.WORKFLOW_BASE_STATE);
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad, nextStateOther)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        when(WorldviewWorkflowHelper.getDefaultStartingBaseAndSubState(any(), anyString(), anyString(), any()))
                .thenReturn(Single.just(new WorkflowUtils.WorkflowState(nextStateOther.getBaseState(), null, nextStateOther.getBaseStateDisplayName(), null)));

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "otherNext", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBeginTransitionMultipleStatesSuccess_withDefault_WithStateSpecified() {
        //otherNext is the default transition, we provide 'next', which is not the default
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }


    @Test
    public void testBeginTransitionMultipleStatesSuccess_withDefault_WithStateSpecified_emptySubWorkflow() {
        initMocksForEmptySubWorkflow("next");
        //otherNext is the default transition, we provide 'next', which is not the default
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBeginTransitionMultipleStatesFailure_withDefault_WithStateSpecified() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "NEVER");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());


        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains(INVALID_TRANSITION));
    }


    @Test
    public void testBeginTransitionMultipleStatesFailure_withDefault_WithStateSpecified_emptySubWorkflow() {
        initMocksForEmptySubWorkflow("NEVER");
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "NEVER");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());


        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains(INVALID_TRANSITION));
    }

    @Test
    public void testBeginTransitionMultipleStatesFailure_noDefault_noStateSpecified() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.putNull(JsonAttributes.WORKFLOW_BASE_STATE);
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob_noDefaultTransition(true, false));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);


        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        when(WorldviewWorkflowHelper.getDefaultStartingBaseAndSubState(any(), anyString(), anyString(), any()))
                .thenReturn(Single.error(new ValidationException(MULTIPLE_STARTING_STATES)));

        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().equals(MULTIPLE_STARTING_STATES));
    }

    @Test
    public void testBeginTransitionMultipleStatesFailure_noDefault_noStateSpecified_emptySubWorkflow() {
        initMocksForEmptySubWorkflow("next");
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.putNull(JsonAttributes.WORKFLOW_BASE_STATE);
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob_noDefaultTransition(true, false));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)),
                        Completable.error(new BadRequestException(INVALID_TRANSITION)));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);


        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        when(WorldviewWorkflowHelper.getDefaultStartingBaseAndSubState(any(), anyString(), anyString(), any()))
                .thenReturn(Single.error(new ValidationException(MULTIPLE_STARTING_STATES)));

        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().equals(MULTIPLE_STARTING_STATES));
    }

    @Test
    public void testBeginTransitionMultipleStatesFailure_withDefault_InvalidTransition() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "NEVER");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(true, false, false, false));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);


        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());

        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains(INVALID_TRANSITION));
    }

    @Test
    public void testBeginTransitionMultipleStatesFailure_NoDefault_InvalidTransition() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "NEVER");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState, nextStateOther)));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob_noDefaultTransition(true, false));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);


        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());

        handler.processMessage(context, payload)
                .test()
                .assertError(err -> err.getMessage().contains(INVALID_TRANSITION));
    }

    @Test
    public void testBeginTransitionMultipleStatesSuccess_NoDefault_WithStateSpecified() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "otherNext");
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        WorkflowUtils.WorkflowState nextStateOther = new WorkflowUtils.WorkflowState("otherNext", "nosegddf");
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob_noDefaultTransition(true, false));
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad, nextStateOther)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(
                        Completable.complete(),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")),
                        Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.isNotEmpty(mpfIntermediateMessage.getMessage().getTransactionObjectId()))
                .assertValue(response -> StringUtils.equals(
                        "otherNext", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testEndWorkflow() {
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of()));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "whatever", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.DONE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    @DisplayName("EndWorkflow testcase when optimistic exception while updating into S3 should rewrite with updated DataVersion")
    public void testEndWorkflowOptimisticLockException() {
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of()));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new OptimisticLockingException("Exception occurred during write into S3")))
                .thenReturn(Single.just(mockWriteResult()));

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "whatever", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.DONE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        verify(context.worldview().tls3(), times(1))
                .upsert(eq(S3TypeEnum.STATIC), eq(ESIndexTypeEnum.MUTABLE), anyString(), any(), any());
    }

    @Test
    public void testBasicTransitionUseBstpa() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(true, false, false, false));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals("IBetThisServiceDoesn'tEvenWork|NotMYType",
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.PENDING.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));
    }

    @Test
    public void testBasicTransitionUseBtpaAndCtpa() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(true, true, false, true));
        WorkflowUtils.WorkflowState subFirstState = new WorkflowUtils.WorkflowState("next", "subNext", "whoIsOnFirst", "subOnFirst");
        WorkflowUtils.WorkflowState subSecondState = new WorkflowUtils.WorkflowState("whatever", "subNextNext", "chickenNext?", "chickenNextNext?");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(subFirstState, subSecondState)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.complete(), Completable.error(
                        new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));
        when(WorldviewWorkflowHelper.executeConditionJavaScript(anyString(), any(), any(),
                any(), any(), any())).thenReturn(Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .doOnEvent((response, e) -> System.out.println("response: " + response.getRequestList().get(0).getPayload()))
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        "subNext", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals("IBetThisServiceDoesn'tEvenWork|NotMYType",
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals("whatever,null:next,subNext",
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.PENDING.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));
    }

    @Test
    public void testBasicTransitionUseNoPostActionIfSnippetListIsEmpty() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, false, false));
        WorkflowUtils.WorkflowState subFirstState = new WorkflowUtils.WorkflowState("next", "subNext", "whoIsOnFirst", "subOnFirst");
        WorkflowUtils.WorkflowState subSecondState = new WorkflowUtils.WorkflowState("whatever", "subNextNext", "chickenNext?", "chickenNextNext?");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(subFirstState, subSecondState)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.complete(), Completable.error(
                        new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));
        when(WorldviewWorkflowHelper.executeConditionJavaScript(anyString(), any(), any(),
                any(), any(), any())).thenReturn(Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .doOnEvent((response, e) -> System.out.println("response: " + response.getRequestList().get(0).getPayload()))
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        "subNext", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.isEmpty(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.isEmpty(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));
    }

    @Test
    public void testBasicTransitionUseExistingBtpaCustomTransitionNewCtpa() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, false, true));
        WorkflowUtils.WorkflowState subFirstState = new WorkflowUtils.WorkflowState("whatever", "subNextNext", "chickenNext?", "chickenNextNext?");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(subFirstState)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.complete(), Completable.error(
                        new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));
        when(WorldviewWorkflowHelper.executeConditionJavaScript(anyString(), any(), any(),
                any(), any(), any())).thenReturn(Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        transformablePayload.put(JsonAttributes.WORKFLOW_SUB_STATE, "subWhatever");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, "IBetThisServiceDoesn'tEvenWork|NotMYType");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION, "whatever,subWhatever:whatever,subNextNext");
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .doOnEvent((response, e) -> System.out.println("response: " + response.getRequestList().get(0).getPayload()))
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "whatever", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        "subNextNext", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals("IBetThisServiceDoesn'tEvenWork|NotMYType",
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals("whatever,subWhatever:whatever,subNextNext",
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));
    }

    @Test
    public void testBasicTransitionRemoveCtpaForNewTransition() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, false, false));
        WorkflowUtils.WorkflowState subFirstState = new WorkflowUtils.WorkflowState("whatever", "subNextNext", "chickenNext?", "chickenNextNext?");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(subFirstState)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.complete(), Completable.error(
                        new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));
        when(WorldviewWorkflowHelper.executeConditionJavaScript(anyString(), any(), any(),
                any(), any(), any())).thenReturn(Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));
        transformablePayload.put(JsonAttributes.WORKFLOW_SUB_STATE, "subWhatever");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.BASE_TRANSITION_POST_ACTION, "IBetThisServiceDoesn'tEvenWork|NotMYType");
        transformablePayload.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                .put(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION, "whatever,subWhatever:whatever,subNextNext");
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .doOnEvent((response, e) -> System.out.println("response: " + response.getRequestList().get(0).getPayload()))
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "whatever", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        "subNextNext", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> StringUtils.equals("IBetThisServiceDoesn'tEvenWork|NotMYType",
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.isEmpty(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));
    }

    @Test
    public void testBasicTransitionUseBstpaWhenDefaultPopulated() {
        WorkflowData workflow = mockWorkflowBlob(true, false, false, false).blockingGet();
        workflow.getTransitions().get(0).messageTypeFqn = MPF_TRANSACTION_WORKFLOW_MESSAGE_TYPE;
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(Single.just(workflow));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));
    }

    @Test
    public void testMoreThanOneConditionFailTransaction() {
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any())).thenReturn(
                Completable.complete(), Completable.complete(), Completable.error(
                        new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));

        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertError(InvalidTransitionConditionsException.class)
                .assertErrorMessage("Zero or More than 1 Conditional Handlers returned True. The following transitions would be valid: [AGAIN, next]");

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(3));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testMoreThanOneConditionFailTransactionHavingBaseStateAndSubstateCombination() {
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "subNext", "nextDisplay", "subNextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any())).thenReturn(
                Completable.complete(), Completable.complete(), Completable.error(
                        new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));

        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertError(InvalidTransitionConditionsException.class)
                .assertErrorMessage("Zero or More than 1 Conditional Handlers returned True. The following transitions would be valid: [AGAIN, {next, subNext}]");

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(3));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testNoConditionsFailTransaction() {
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState("next", "nextDisplay");
        WorkflowUtils.WorkflowState nextStateBad = new WorkflowUtils.WorkflowState("NEVER", "asdf");
        WorkflowUtils.WorkflowState nextStateStillBad = new WorkflowUtils.WorkflowState("AGAIN", "1234");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextStateStillBad, nextState, nextStateBad)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any())).thenReturn(
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));

        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertError(InvalidTransitionConditionsException.class)
                .assertErrorMessage("Zero or More than 1 Conditional Handlers returned True. The following transitions would be valid: []");

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(3));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testConditionSnippet() {
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, false, false));
        WorkflowUtils.WorkflowState subFirstState = new WorkflowUtils.WorkflowState("whatever", "subNext", "whoIsOnFirst", "subOnFirst");
        WorkflowUtils.WorkflowState subSecondState = new WorkflowUtils.WorkflowState("whatever", "subNextNext", "chickenNext?", "chickenNextNext?");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(subFirstState, subSecondState)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.complete(), Completable.error(
                        new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));
        when(WorldviewWorkflowHelper.executeConditionJavaScript(anyString(), any(), any(),
                any(), any(), any())).thenReturn(Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));

        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(
                        response.getRequestList().get(0).getMessageType(), "workflow-manager:generic-transaction-workflow-response:v1"));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(2));
        WorldviewWorkflowHelper.executeConditionJavaScript(anyString(),
                any(), any(), any(), any(), any());
    }

    @Test
    public void testNoConditionSnippetOnFailedConditionEvent() {
        WorkflowUtils.WorkflowState firstState = new WorkflowUtils.WorkflowState("next", "whoIsOnFirst");
        WorkflowUtils.WorkflowState secondState = new WorkflowUtils.WorkflowState("secondNext", "chickenNext?");
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(firstState, secondState)));
        when(WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any()))
                .thenReturn(Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something else]")));
        when(WorldviewWorkflowHelper.executeConditionJavaScript(anyString(), any(), any(),
                any(), any(), any())).thenReturn(Completable.complete(),
                Completable.error(new BadRequestException(INVALID_TRANSITION + "from [something] to [something another]")));

        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertError(InvalidTransitionConditionsException.class)
                .assertErrorMessage("Zero or More than 1 Conditional Handlers returned True. The following transitions would be valid: []");

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(2));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(0));
        WorldviewWorkflowHelper.executeConditionJavaScript(anyString(),
                any(), any(), any(), any(), any());
    }

    @Test
    public void testBasicTransitionPopulateB2bInfo() {
        transformablePayload.getJsonObject(JsonAttributes.DATA).put(B2B_TRANSACTION,
                TLJsonObject.of(Map.of(SENDER_NETWORK_NODE_ID, "senderGuid")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertNoErrors()
                .assertValue(response -> 1 == response.getRequestList().size())
                .assertValue(response -> {
                    TLJsonObject payloadJson = TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get();
                    return StringUtils.equals("STATIC#tracelink_twf/00/objectType=appName:objectType/id=00000000-0000-0000-0000-000000000000",
                            payloadJson.getString(JsonAttributes.ID));
                })
                .assertValue(response -> 0 == response.getFactList().size())
                .assertValue(response -> StringUtils.equals(mpfIntermediateMessage.getMessage().getTransactionObjectId(), TRANSACTION_ID))
                .assertValue(response -> StringUtils.equals(
                        "next", TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get().getString(JsonAttributes.WORKFLOW_BASE_STATE)))
                .assertValue(response -> StringUtils.equals(
                        MPF_TRANSACTION_WORKFLOW_MESSAGE_RESPONSE_TYPE, response.getRequestList().get(0).getMessageType()))
                .assertValue(response -> TLDeciderReturnV2.ActionType.DECIDER_RESPONSE.equals(response.getActionType()))
                .assertValue(response -> StringUtils.equals(TransitionPostActionStatus.BTPA_AND_CTPA_COMPLETED.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.TRANSITION_POST_ACTION_STATUS).toString()))
                .assertValue(response -> StringUtils.equals("partnerCompany",
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                                .get()
                                .getJsonObject(JsonAttributes.DATA)
                                .getValue(JsonAttributes.PARTNER_NETWORK_NODE_ID).toString()))
                .assertValue(response -> Objects.isNull(TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload())
                        .get()
                        .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.BASE_TRANSITION_POST_ACTION)))
                .assertValue(response -> StringUtils.equals(TransactionProcessStatus.ACTIVE.value(),
                        TLJsonObject.tlMapFrom(response.getRequestList().get(0).getPayload()).get()
                                .getJsonObject(JsonAttributes.TRANSACTION_DETAILS).getString(JsonAttributes.PROCESS_STATUS)));

        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, times(1));
        WorldviewWorkflowHelper.sendConditionEvent(any(), any(), any());
    }

    @Test
    public void testBeginToNextStateErrorTransition() {
        mpfIntermediateMessage.getMessage().setTransactionObjectId(null);
        transformablePayload.put(JsonAttributes.WORKFLOW_BASE_STATE, "next");
        when(tls3ClientRx.upsert(any(), any(), any(), any(), any()))
                .thenReturn(Single.error(new BadRequestException("The event saved changes to your object and "
                        + "transitioned, but post-transition events failed.")));
        SingleMessageImpl<TLJsonObject> payload = new SingleMessageImpl<>(mpfIntermediateMessage, transformablePayload);

        handler.processMessage(context, payload)
                .test()
                .assertError(BadRequestException.class)
                .assertErrorMessage("The event saved changes to your object and transitioned, but post-transition"
                        + " events failed.");
        assertTrue(payload.getPayloadWrapper().getTransactionObjectId() != null);
        PowerMockito.verifyStatic(WorldviewWorkflowHelper.class, never());
        WorldviewWorkflowHelper.processTransition(any(), anyBoolean(), any(), any(), any(), any(), any(), any());
    }

    private Single<WorkflowData> mockWorkflowBlob(
            boolean addMpfToTransition, boolean includeSubWorkflow, boolean isSubWorkflowEmpty, boolean addCtpa) {
        WorkflowData workflowData = new WorkflowData();
        workflowData.setBaseStates(new ArrayList<>());
        workflowData.setObjectTypeId("mockObjectTypeId");
        workflowData.setApplicationId("mockApplicationId");
        workflowData.withPauseMessageFlowTypeFqn("PauseMessageFlowType");
        ArrayList<WorkflowData.Transition> transitionList = new ArrayList<>();
        transitionList.add(new WorkflowData.Transition("whatever", "next", "lol", "PreciousBooty", "Unworthy", false));
        transitionList.add(new WorkflowData.Transition("Begin", "next", "eargddf", "why", "help", false));
        transitionList.add(new WorkflowData.Transition("Begin", "otherNext", "nosegddf", "what", "ayuda", true));
        if (addMpfToTransition) {
            transitionList.get(0).messageService = "IBetThisServiceDoesn'tEvenWork";
            transitionList.get(0).messageTypeFqn = "NotMYType";
        }
        if(includeSubWorkflow && isSubWorkflowEmpty) {
            SubWorkflowData subWorkflowData = new SubWorkflowData();
            subWorkflowData.setSubWorkflowId("mockSubWorkflowId");
            subWorkflowData.setObjectTypeFqn("mockApp:ext_mockSubType");
            subWorkflowData.setContextualOwner("mockContextualOwnerId");
            workflowData.setSubWorkflow(subWorkflowData);
        } else if(includeSubWorkflow) {
            workflowData.setSubWorkflow(mockSubworkflowBlob(addCtpa));
        }
        workflowData.setTransitions(transitionList);
        workflowData.setDescription("mockTransition");
        return Single.just(workflowData);
    }

    private Single<WorkflowData> mockWorkflowBlob_noDefaultTransition(boolean addMpfToTransition, boolean includeSubWorkflow) {
        WorkflowData workflowData = new WorkflowData();
        workflowData.setBaseStates(new ArrayList<>());
        workflowData.setObjectTypeId("mockObjectTypeId");
        workflowData.setApplicationId("mockApplicationId");
        workflowData.withPauseMessageFlowTypeFqn("PauseMessageFlowType");
        ArrayList<WorkflowData.Transition> transitionList = new ArrayList<>();
        transitionList.add(new WorkflowData.Transition("whatever", "next", "lol", "PreciousBooty", "Unworthy", false));
        transitionList.add(new WorkflowData.Transition("Begin", "next", "eargddf", "why", "help", false));
        transitionList.add(new WorkflowData.Transition("Begin", "otherNext", "nosegddf", "what", "ayuda", false));
        if (addMpfToTransition) {
            transitionList.get(0).messageService = "IBetThisServiceDoesn'tEvenWork";
            transitionList.get(0).messageTypeFqn = "NotMYType";
        }
        if(includeSubWorkflow) {
            workflowData.setSubWorkflow(mockSubworkflowBlob(false));
        }
        workflowData.setTransitions(transitionList);
        workflowData.setDescription("mockTransition");
        return Single.just(workflowData);
    }

    private SubWorkflowData mockSubworkflowBlob(boolean addCtpa) {
        SubWorkflowData subWorkflowData = new SubWorkflowData();
        subWorkflowData.setSubWorkflowId("mockSubworkflowId");
        List<SubWorkflowData.SubState> subStates = new ArrayList<>();
        subStates.add(new SubWorkflowData.SubState("Dev", "DevImplementation", "DevImplementation", true));
        subStates.add(new SubWorkflowData.SubState("Dev", "DevTesting", "DevTesting", false));
        subStates.add(new SubWorkflowData.SubState("Qa", "QaTesting", "QaTesting", false));
        subStates.add(new SubWorkflowData.SubState("Qa", "QaEvidence", "QaEvidence", false));
        subWorkflowData.setSubStates(subStates);
        ArrayList<SubWorkflowData.CustomTransition> customTransitionList = new ArrayList<>();
        ArrayList<SubWorkflowData.CodeSnippit> conditionCodeSnippet = new ArrayList<>();
        ArrayList<SubWorkflowData.CodeSnippit> transitionSnippet = addCtpa
                ? new ArrayList<>(List.of(new SubWorkflowData.CodeSnippit()))
                : new ArrayList<>();
        subWorkflowData.setObjectTypeFqn("mockApp:mockObjectTypeId:v1");
        subWorkflowData.setConnectedSolution("mockConnectedSolution");
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "subNext",
                        "nosegddf", "who", "subHelp", "whatever",
                        "whatever", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("subWhatever", "subNextNext",
                        "nosegddf", "who", "subHelp", "whatever",
                        "whatever", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "subNext",
                        "nosegddf", "who", "subHelp", "whatever",
                        "next", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));

        //for subType testing
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "DevImplementation",
                        "ToDevImplementation", "ToDevImplementation", "ToDevImplementation", "Begin",
                        "Dev", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("DevImplementation", "DevTesting",
                        "ToDevTesting", "ToDevTesting", "ToDevTesting", "Dev",
                        "Dev", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("DevTesting", null,
                        "ToDevComplete", "ToDevComplete", "ToDevComplete", "Dev",
                        "DevComplete", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "QaTesting",
                        "ToQaTesting", "ToQaTesting", "ToQaTesting", "DevComplete",
                        "Qa", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("QaTesting", "QaEvidence",
                        "ToQaEvidence", "ToQaEvidence", "ToQaEvidence", "Qa",
                        "Qa", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("QaEvidence", null,
                        "Done", "Done", "Done", "Qa",
                        "Done", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        subWorkflowData.setCustomTransitions(customTransitionList);
        return subWorkflowData;
    }

    private SubWorkflowData mockSubworkflowBlob_noDefaultTransition() {
        SubWorkflowData subWorkflowData = new SubWorkflowData();
        subWorkflowData.setSubWorkflowId("mockSubworkflowId");
        List<SubWorkflowData.SubState> subStates = new ArrayList<>();
        subStates.add(new SubWorkflowData.SubState("Dev", "DevImplementation", "DevImplementation", true));
        subStates.add(new SubWorkflowData.SubState("Dev", "DevTesting", "DevTesting", false));
        subStates.add(new SubWorkflowData.SubState("Qa", "QaTesting", "QaTesting", true));
        subStates.add(new SubWorkflowData.SubState("Qa", "QaEvidence", "QaEvidence", false));
        subWorkflowData.setSubStates(subStates);
        ArrayList<SubWorkflowData.CustomTransition> customTransitionList = new ArrayList<>();
        ArrayList<SubWorkflowData.CodeSnippit> conditionCodeSnippet = new ArrayList<>();
        ArrayList<SubWorkflowData.CodeSnippit> transitionSnippet = new ArrayList<>();
        subWorkflowData.setObjectTypeFqn("mockApp:mockObjectTypeId:v1");
        subWorkflowData.setConnectedSolution("mockConnectedSolution");
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "DevImplementation",
                        "ToDevImplementation", "ToDevImplementation", "ToDevImplementation", "Begin",
                        "Dev", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("DevImplementation", "DevTesting",
                        "ToDevTesting", "ToDevTesting", "ToDevTesting", "Dev",
                        "Dev", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("DevTesting", null,
                        "ToDevComplete", "ToDevComplete", "ToDevComplete", "Dev",
                        "DevComplete", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "QaTesting",
                        "SkipDev", "SkipDev", "SkipDev", "Begin",
                        "Qa", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition(null, "QaTesting",
                        "ToQaTesting", "ToQaTesting", "ToQaTesting", "DevComplete",
                        "Qa", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("QaTesting", "QaEvidence",
                        "ToQaEvidence", "ToQaEvidence", "ToQaEvidence", "Qa",
                        "Qa", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        customTransitionList.add(
                new SubWorkflowData.CustomTransition("QaEvidence", null,
                        "Done", "Done", "Done", "Qa",
                        "Done", conditionCodeSnippet, transitionSnippet, "mockOwnerId"));
        subWorkflowData.setCustomTransitions(customTransitionList);
        return subWorkflowData;
    }

    private PutObjectResponse createPutObjectResponse() {
        return PutObjectResponse.builder()
                .eTag("my-tag")
                .expiration(Instant.now().toString())
                .requestCharged(RequestCharged.REQUESTER)
                .versionId(uuid())
                .build();
    }

    private Single<BulkResponse> mockBulkResponse() {
        return Single.just(new BulkResponse(new BulkItemResponse[1], 0));
    }

    private void initMocksForEmptySubWorkflow(String nextStateName) {
        when(WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(any(), any(), any(), anyBoolean()))
                .thenReturn(Single.just(Triple.of("mockSubWorkflowId", "wfVersion", "ownerId")));
        WorkflowUtils.WorkflowState nextState = new WorkflowUtils.WorkflowState(nextStateName, nextStateName);
        when(WorldviewWorkflowHelper.getNextStatesInWorkflow(any(), any(), any(), any(), any()))
                .thenReturn(Single.just(List.of(nextState)));
        when(WorldviewWorkflowHelper.getWorkflowData(any(), any(), any(), any()))
                .thenReturn(mockWorkflowBlob(false, true, true, false));
    }
}
