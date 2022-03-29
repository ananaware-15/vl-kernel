/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessage;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturnSuccess;
import com.tracelink.dnp.api.messages.TLEndProcessingMessage;
import com.tracelink.dnp.api.messages.TLFactMessage;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageController;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.impl.future.FailedFuture;
import io.vertx.core.impl.future.SucceededFuture;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidPidMappingException;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.awscore.exception.AwsServiceException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.AWS_SERVICE_EXCEPTION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_POLL_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MAX_MESSAGE_PROCESSING_TIME_IN_MINS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DEFAULT_DECIDER_NOTATION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternalLargePayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anySetOf;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFConsumer.
 * <p>
 * Create 30JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({MPFS3HelperImpl.class, MPFConsumer.class,
        ProducerRegistry.class, MPFConfigRetrieverRegistry.class, WorldviewClientRxImpl.class,
        TLDBDelegatorsCache.class, ClassLoader.class, TLAuthzTokenFactory.class,
        EventUtils.class, DnpContextRxImpl.class, TimerClientRxImpl.class,
        TransportClientRxImpl.class, KafkaProducer.class, KafkaConsumer.class, Producer.class,
        PrefixLookupManagerVertex.class, VaultKeyLoader.class,
        TLDecidersRepo.class, SolutionIdCache.class, SMClientRxFactory.class, JsonSchemaManager.class})
public class MPFConsumerTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";
    public static final int TIME_TO_SLEEP = 5000;
    public static final long TIME_TO_AWAIT = 6L;

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3HelperImpl;

    private static ProducerRegistry producerRegistry;
    private static PrefixLookupManagerVertex prefixLookupManager;
    private static TLMessageHandlerRegistry handlerRegistry;
    private static WorldviewClientRxImpl worldviewClientRxImpl;
    private static WorldviewClientRxImpl.WALRxClientBuilder walRxClientBuilder;
    private static TLDBDelegatorsCache tldbDelegatorCache;
    private static TLDBDelegator tldbDelegator;
    private static S3ClientRx s3ClientRx;
    private static TLAuthzTokenFactory tlAuthzTokenFactory;
    private static TLAuthzTokenClient tlAuthzTokenClient;
    private static TimerClientRxImpl timerClientRx;
    private static TransportClientRxImpl transportClientRx;
    private static EventClientRxImpl eventClientRx;
    private static VaultClient vaultClient;

    private static KafkaConsumer kafkaConsumer;
    private static io.vertx.kafka.client.consumer.KafkaConsumer kafkaConsumerDelegate;
    private static KafkaProducer kafkaProducer;
    private static io.vertx.kafka.client.producer.KafkaProducer kafkaProducerDelegate;
    private static Producer producer;
    private static MPFConsumer mpfConsumer;
    private static MPFConsumer spiedMpfConsumer;
    private Observable<KafkaConsumerRecord> consumerRecordObservable;
    private static MPFContextReqsCarrier contextReqs;
    private static MPFS3Client mpfs3Client;
    private static Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;

    private static ClassLoader classLoader;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>>>> assignmentCallbackCaptor =
            ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<Set<io.vertx.kafka.client.common.TopicPartition>> assignmentSuccessResponse;
    private static Set<io.vertx.kafka.client.common.TopicPartition> assignmentSuccessResult;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<OffsetAndMetadata>>> committedCallbackCaptor =
            ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<OffsetAndMetadata> committedSuccessResponse;
    private static OffsetAndMetadata committedSuccessResult;
    private static final long COMMITTED_OFFSET = 2;

    @Captor
    ArgumentCaptor<Handler<AsyncResult<Void>>> seekCallbackCaptor = ArgumentCaptor.forClass(Handler.class);
    private static AsyncResult<Void> seekSuccessResponse;

    @Captor
    ArgumentCaptor<io.vertx.kafka.client.common.TopicPartition> seekPartitionCaptor =
            ArgumentCaptor.forClass(io.vertx.kafka.client.common.TopicPartition.class);

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                             TLObject payload) {
            System.out.println("processMessage.");
            return null;
        }
    }

    public static class DeciderTestProcessor extends DnpDeciderProcessorRx {

        String name;

        public DeciderTestProcessor(DnpMessageProcessorBuilder messageProcessorBuilder, String name) {
            super(messageProcessorBuilder);
            this.name = name;
        }

        @Override
        protected Single<TLDeciderMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage) {
            System.out.println("DeciderTestProcessor.handleMessage.");
            TLFactMessage factMessage = new TLFactMessage();
            factMessage.setMessageType(FACT_MESSAGE_TYPE);
            factMessage.setPayload(new HelloResponse());
            List<TLFactMessage> facts = new ArrayList<>();
            facts.add(factMessage);
            TLDeciderMessage deciderMessage = new TLEndProcessingMessage();
            deciderMessage.setMessageType(DECIDER_MESSAGE_TYPE);
            deciderMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
            deciderMessage.setPayload(new HelloResponse());
            TLDeciderMessageReturnSuccess deciderMessageReturn = new TLDeciderMessageReturnSuccess();
            deciderMessageReturn.setFacts(facts);
            deciderMessageReturn.setDeciderMessage(deciderMessage);
            return Single.just(deciderMessageReturn);
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public String getFQN() {
            return name;
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MPFConsumerTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MPFConsumerTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {

        init();

        Vertx vertx = Vertx.vertx();

        classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        memcachedClientDelegateMap = Maps.newConcurrentMap();

        JsonObject moduleConfig = new JsonObject(moduleContext.getConfigMap());

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any())).thenReturn(Completable.complete());

        var handler = new TLDeciderTest();
        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withMessageHandler(handler)
                .withScanRecord(createScanRecord(handler))
                .withLicensePlate(LICENSE_PLATE);
        DnpBaseDeciderProcessor dnpBaseDeciderProcessor1 =
                new MPFConsumerTest.DeciderTestProcessor(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE);
        DnpBaseDeciderProcessor dnpBaseDeciderProcessor2 =
                new MPFConsumerTest.DeciderTestProcessor(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DEFAULT_DECIDER_NOTATION);

        handlerRegistry = new TLMessageHandlerRegistry();
        handlerRegistry.getDeciderHandlers().addDecider(dnpBaseDeciderProcessor1);
        handlerRegistry.getDeciderHandlers().addDecider(dnpBaseDeciderProcessor2);
        handlerRegistry.getDeciderHandlers().addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        tlAuthzTokenClient = mock(TLAuthzTokenClient.class);
        when(tlAuthzTokenClient.initialize(anyString())).thenReturn(Single.just(tlAuthzTokenClient));

        tlAuthzTokenFactory = mock(TLAuthzTokenFactory.class);
        when(tlAuthzTokenFactory.getTokenClient(any(DnpContextBuilder.class)))
                .thenReturn(Single.just(tlAuthzTokenClient));

        mockStatic(TLAuthzTokenFactory.class);
        when(TLAuthzTokenFactory.getInstance()).thenReturn(tlAuthzTokenFactory);

        timerClientRx = mock(TimerClientRxImpl.class);
        mockStatic(TimerClientRxImpl.class);
        whenNew(TimerClientRxImpl.class).withAnyArguments().thenReturn(timerClientRx);

        transportClientRx = mock(TransportClientRxImpl.class);
        eventClientRx = mock(EventClientRxImpl.class);
        when(transportClientRx.events()).thenReturn(eventClientRx);
        mockStatic(TransportClientRxImpl.class);
        whenNew(TransportClientRxImpl.class).withAnyArguments().thenReturn(transportClientRx);

        vaultClient = mock(VaultClient.class);
        mockStatic(SMClientRxFactory.class);
        when(SMClientRxFactory.getInstance(any(), any(), any())).thenReturn(Maybe.just(vaultClient));
        when(vaultClient.initialize()).thenReturn(Completable.complete());

        worldviewClientRxImpl = mock(WorldviewClientRxImpl.class);

        walRxClientBuilder = mock(WorldviewClientRxImpl.WALRxClientBuilder.class);
        when(walRxClientBuilder.withTLDB(any(TLDBClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withMemcached(any(MemcachedClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withS3(any(S3ClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.withElasticsearch(any(ElasticsearchClientRx.class))).thenReturn(walRxClientBuilder);
        when(walRxClientBuilder.build()).thenReturn(worldviewClientRxImpl);

        mockStatic(WorldviewClientRxImpl.class);
        when(WorldviewClientRxImpl.builder()).thenReturn(walRxClientBuilder);

        tldbDelegator = mock(TLDBDelegator.class);
        tldbDelegatorCache = mock(TLDBDelegatorsCache.class);
        when(tldbDelegatorCache.getClient(any(Vertx.class), any(ModuleContext.class), any(DbConfig.class)))
                .thenReturn(Maybe.just(tldbDelegator));

        mockStatic(TLDBDelegatorsCache.class);
        when(TLDBDelegatorsCache.getInstance()).thenReturn(tldbDelegatorCache);

        s3ClientRx = mock(S3ClientRxImpl.class);

        prefixLookupManager = mock(PrefixLookupManagerVertex.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyBoolean(), any(DNPMessageHeaderInternal.class))).thenReturn(
                Single.just(Pair.of(new DNPMessageHeaderInternal(), PREFIX)));
        when(prefixLookupManager.resolveTlRegionPrefixViaRedis(any(), any()))
                .thenReturn(Single.error(new NotFoundException("Route for different region not found.")));
        when(prefixLookupManager.resolvePrefix(any(), any()))
                .thenAnswer(inv -> {
                    HeadersInternalRequestHeaderV2 hdr = inv.getArgument(0);
                    String appName = hdr.getContext().getAppName();
                    return Single.just(Pair.of(hdr, appName + ":"));
                });

        mpfs3HelperImpl = mock(MPFS3HelperImpl.class);
        MPFKafkaMessageInternal kafkaMessageInternal = createMockDeciderMPFKafkaMessageInternal(contextLogger);
        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class), any(
                MPFContextReqsCarrier.class)))
                .thenReturn(Single.just(kafkaMessageInternal));
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFContextReqsCarrier.class), any(Timer.Sample.class)))
                .thenReturn(Single.just(messageInternal));

        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class), any(
                MPFS3Client.class)))
                .thenReturn(Single.just(kafkaMessageInternal));
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFS3Client.class), any(Timer.Sample.class)))
                .thenReturn(Single.just(messageInternal));

        mockStatic(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));

        kafkaConsumer = mock(KafkaConsumer.class);

        kafkaConsumerDelegate = mock(io.vertx.kafka.client.consumer.KafkaConsumer.class);
        when(kafkaConsumerDelegate.commit(anyMap())).thenReturn(Future.succeededFuture());

        when(kafkaConsumer.getDelegate()).thenReturn(kafkaConsumerDelegate);
        when(kafkaConsumer.rxSubscribe(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxUnsubscribe()).thenReturn(Completable.complete());
        when(kafkaConsumer.rxCommit()).thenReturn(Completable.complete());
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);

        mockStatic(KafkaConsumer.class);
        when(KafkaConsumer.create(any(Vertx.class), anyMap())).thenReturn(kafkaConsumer);

        assignmentSuccessResult = new HashSet<>();
        assignmentSuccessResult.add(new io.vertx.kafka.client.common.TopicPartition(TOPIC,0));
        assignmentSuccessResult.add(new io.vertx.kafka.client.common.TopicPartition(TOPIC, 1));
        assignmentSuccessResponse = new SucceededFuture(assignmentSuccessResult);

        committedSuccessResult = new OffsetAndMetadata(COMMITTED_OFFSET,"");
        committedSuccessResponse = new SucceededFuture<>(committedSuccessResult);

        seekSuccessResponse = new SucceededFuture<>(null);

        producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        kafkaProducerDelegate = mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.rxInitTransactions()).thenReturn(Completable.complete());
        when(kafkaProducer.rxBeginTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(kafkaProducer.rxCommitTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxAbortTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.getDelegate()).thenReturn(kafkaProducerDelegate);

        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        contextReqs = new MPFContextReqsCarrier(mock(VaultKeyLoader.class), prefixLookupManager,
                mock(PolicyVerifier.class), ContextPoolHelper::getGraalContextPoolForHandler);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        MPFConsumer.MPFConsumerConfig consumerConfig = new MPFConsumer.MPFConsumerConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll);

        mpfs3Client = mock(MPFS3Client.class);

        mpfConsumer = new MPFConsumer(vertx, moduleContext, handlerRegistry, contextLogger, consumerConfig,
                contextReqs, mpfs3Client);
        spiedMpfConsumer = spy(mpfConsumer);
    }

    @Test
    public void startPollTrueSuccessTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume(anySet());
        verify(kafkaConsumer, atLeastOnce()).pause(anySet());
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never())
                .getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                        any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class));
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
    }

    @Test
    public void startPollFalseSuccessTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());

        spiedMpfConsumer.startPoll(false)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFContextReqsCarrier.class));
        verify(kafkaProducer, never()).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, never()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxCommitTransaction();
    }

    @Test
    public void stopPollSuccessTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());

        spiedMpfConsumer.startPoll(true)
                .andThen(spiedMpfConsumer.stopPoll())
                .test()
                .assertResult()
                .await();
        assertTrue(spiedMpfConsumer.isShuttingDown());
    }

    @Test
    public void kafkaTransactionS3RetrievalFailureTest() throws InterruptedException {
        consumerRecordObservable = Observable.defer(() -> Observable.just(getMockLargeKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);

        assertFalse(spiedMpfConsumer.isShuttingDown());
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFS3Client.class), any(Timer.Sample.class))).thenReturn(
                Single.error(AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume(anySet());
        verify(kafkaConsumer, atLeastOnce()).pause(anySet());
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, atLeastOnce())
                .getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                        any(MPFS3Client.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, never()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFContextReqsCarrier.class));
        verify(kafkaProducer, never()).rxSend(any(KafkaProducerRecord.class));
    }

    @Test
    public void kafkaTransactionS3SaveFailureTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class))).thenReturn(
                Single.error(AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume(anySet());
        verify(kafkaConsumer, atLeastOnce()).pause(anySet());
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never())
                .getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                        any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class));
        verify(kafkaProducer, never()).rxSend(any(KafkaProducerRecord.class));
    }

    @Test
    public void kafkaTransactionFailureTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume(anySet());
        verify(kafkaConsumer, atLeastOnce()).pause(anySet());
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class));
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
    }

    @Test
    public void isMessageConsumptionPausedNoProcessingTest() {
        Set<io.vertx.kafka.client.common.TopicPartition> noPausedPartitionResult = new HashSet<>();
        Set<io.vertx.kafka.client.common.TopicPartition> somePausedPartitionResult = new HashSet<>();
        somePausedPartitionResult.add(new io.vertx.kafka.client.common.TopicPartition());

        spiedMpfConsumer.isMessageConsumptionPaused().test().assertResult(false);

        spiedMpfConsumer.init().test().assertResult().awaitCount(1);

        when(kafkaConsumer.rxPaused())
                .thenReturn(Single.just(noPausedPartitionResult))
                .thenReturn(Single.just(somePausedPartitionResult));

        spiedMpfConsumer.isMessageConsumptionPaused().test().assertResult(false);
        spiedMpfConsumer.isMessageConsumptionPaused().test().assertResult(true);
    }

    @Test
    public void isMessageConsumptionPausedWithProcessingTest() {
        assertFalse(spiedMpfConsumer.isShuttingDown());

        Set<io.vertx.kafka.client.common.TopicPartition> noPausedPartitionResult = new HashSet<>();
        Set<io.vertx.kafka.client.common.TopicPartition> somePausedPartitionResult = new HashSet<>();
        somePausedPartitionResult.add(new io.vertx.kafka.client.common.TopicPartition());

        spiedMpfConsumer.isMessageConsumptionPaused().test().assertResult(false);

        spiedMpfConsumer.startPoll(true).test().assertResult().awaitCount(1);

        when(kafkaConsumer.rxPaused())
                .thenReturn(Single.just(noPausedPartitionResult))
                .thenReturn(Single.just(somePausedPartitionResult));

        spiedMpfConsumer.isMessageConsumptionPaused().test().assertResult(false);
        spiedMpfConsumer.isMessageConsumptionPaused().test().assertResult(false);

        spiedMpfConsumer.stopPoll().test().assertResult().awaitCount(1);
    }

    @Test
    public void resumeKafkaConsumerWhileProcessingTest() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);
        spiedMpfConsumer.pauseMessageConsumption()
                .andThen(spiedMpfConsumer.resumeMessageConsumption())
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);
        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, times(1)).pause(anySet());
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, times(1)).resume(anySet());
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never())
                .getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                        any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class));
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
    }

    @Test
    public void setKafkaOffsetsSuccessTest() throws InterruptedException {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler handler = seekCallbackCaptor.getValue();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, never()).resume();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentException() throws InterruptedException {
        when(kafkaConsumer.assignment(any()))
                .thenThrow(new RuntimeException(KAFKA_ERROR_THROWN));
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentNull() throws InterruptedException {
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(new FailedFuture("Failed assignment"));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_assignmentFailed() throws InterruptedException {
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(new SucceededFuture<>(null));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedExceptionSeekSuccess() throws InterruptedException {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer).committed(any(), any());
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), seekCallbackCaptor.capture());
        seekCallbackCaptor.getAllValues().forEach(handler -> handler.handle(seekSuccessResponse));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedAllNullSeekException() throws InterruptedException {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer)
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new SucceededFuture(null));
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, times(1))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        committedHandler.handle(new SucceededFuture(null));
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), any());
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedAllFailedSeekFailed() throws InterruptedException {
        resumeKafkaConsumer();
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new FailedFuture<>("Committed failed"));
        verify(kafkaConsumer, never()).resume();
        committedHandler.handle(new FailedFuture<>("Committed failed"));
        verify(kafkaConsumer, times(2))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), seekCallbackCaptor.capture());
        Handler<AsyncResult<Void>> seekHandler = seekCallbackCaptor.getValue();
        seekHandler.handle(new FailedFuture<>("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        seekHandler.handle(new FailedFuture<>("Failed seek"));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_committedPartialNull() throws InterruptedException {
        resumeKafkaConsumer();
        callAssignmentSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        Handler committedHandler = committedCallbackCaptor.getValue();
        committedHandler.handle(new SucceededFuture(null));
        verify(kafkaConsumer, never()).resume();
        committedHandler.handle(committedSuccessResponse);
        verify(kafkaConsumer, times(1))
                .seek(any(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        seekCallbackCaptor.getValue().handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1))
                .seekToBeginning(any(io.vertx.kafka.client.common.TopicPartition.class), seekCallbackCaptor.capture());
        seekCallbackCaptor.getValue().handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekException() throws InterruptedException {
        doThrow(new RuntimeException(KAFKA_ERROR_THROWN)).when(kafkaConsumer).seek(any(), anyLong(), any());
        resumeKafkaConsumer();
        callCommittedSuccessfully();
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekFailure() throws InterruptedException {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler handler = seekCallbackCaptor.getValue();
        handler.handle(new FailedFuture("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        handler.handle(new FailedFuture("Failed seek"));
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    @Test
    public void setKafkaOffsetsFailureTest_seekPartialFailure() throws InterruptedException {
        resumeKafkaConsumer();
        callCommittedSuccessfully();

        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .seek(seekPartitionCaptor.capture(), eq(COMMITTED_OFFSET), seekCallbackCaptor.capture());
        Handler handler = seekCallbackCaptor.getValue();
        handler.handle(new FailedFuture("Failed seek"));
        verify(kafkaConsumer, never()).resume();
        handler.handle(seekSuccessResponse);
        verify(kafkaConsumer, times(1)).resume();

        assertTrue(assignmentSuccessResult.containsAll(seekPartitionCaptor.getAllValues()));
    }

    private void resumeKafkaConsumer() throws InterruptedException {
        spiedMpfConsumer.init()
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.pauseMessageConsumption()
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.resumeMessageConsumption()
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);
    }

    private void callAssignmentSuccessfully() {
        verify(kafkaConsumer, times(1)).assignment(assignmentCallbackCaptor.capture());
        assignmentCallbackCaptor.getValue().handle(assignmentSuccessResponse);
    }

    private void callCommittedSuccessfully() {
        callAssignmentSuccessfully();
        verify(kafkaConsumer, times(assignmentSuccessResult.size()))
                .committed(any(), committedCallbackCaptor.capture());
        committedCallbackCaptor.getAllValues().forEach(handler -> handler.handle(committedSuccessResponse));
    }

    @Test
    public void kafkaPidMappingFailureTest_rxSend() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class)))
                .thenReturn(Single.error(new InvalidPidMappingException(KAFKA_ERROR_THROWN)))
                .thenReturn(Single.just(getMockRecordMetadata()));

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, times(1)).toObservable();
        verify(kafkaConsumer, times(1)).resume(anySet());
        verify(kafkaConsumer, times(1)).pause(anySet());
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class));

        verify(kafkaProducer, times(3)).rxSend(any(KafkaProducerRecord.class));
    }

    @Test
    public void kafkaPidMappingFailureTest_rxBeginTransaction() throws InterruptedException {
        assertFalse(spiedMpfConsumer.isShuttingDown());
        when(kafkaProducer.rxBeginTransaction())
                .thenReturn(Completable.error(new InvalidPidMappingException(KAFKA_ERROR_THROWN)))
                .thenReturn(Completable.complete());

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer, times(1)).toObservable();
        verify(kafkaConsumer, times(1)).resume(anySet());
        verify(kafkaConsumer, times(1)).pause(anySet());
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class),
                any(MPFS3Client.class));



        verify(kafkaProducer, times(2)).rxSend(any(KafkaProducerRecord.class));
    }

    @Test
    public void testOffsetMapCalculation() throws Exception {
        KafkaConsumerRecord kafkaConsumerRecord =  new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1",  1, 10, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord1 =  new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1",  1, 1, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord2 =  new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1",  1, 6, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord3 =  new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1",  2, 3, "key", "val")));
        KafkaConsumerRecord kafkaConsumerRecord4 =  new KafkaConsumerRecord(
                new KafkaConsumerRecordImpl(
                        new ConsumerRecord("topic-1",  2, 4, "key", "val")));
        Map<io.vertx.kafka.client.common.TopicPartition, OffsetAndMetadata> res =
                Whitebox.invokeMethod(mpfConsumer, "sortedOffsetMap",
                        List.of(kafkaConsumerRecord, kafkaConsumerRecord1, kafkaConsumerRecord2, kafkaConsumerRecord3,
                                kafkaConsumerRecord4));
        assertEquals(2, res.size());
        assertTrue(res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 1)).getOffset() == 11);
        assertTrue(res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 2)).getOffset() == 5);
    }

    @Test
    public void testConsumerRecreateOnCommitFailedException() throws InterruptedException {
        when(kafkaConsumer.getDelegate().commit(anyMap()))
                .thenThrow(new CommitFailedException())
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfConsumer.isShuttingDown());

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer.getDelegate(), times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxUnsubscribe();
        verify(spiedMpfConsumer, times(2)).startPoll(true);

        spiedMpfConsumer.stopPoll();
    }

    @Test
    public void testConsumerRecreateOnCommitFailedFuture() throws InterruptedException {
        when(kafkaConsumer.getDelegate().commit(anyMap()))
                .thenReturn(Future.failedFuture(new CommitFailedException()))
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfConsumer.isShuttingDown());

        spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        Thread.sleep(TIME_TO_SLEEP);

        verify(kafkaConsumer.getDelegate(), times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxUnsubscribe();
        verify(spiedMpfConsumer, times(2)).startPoll(true);

        spiedMpfConsumer.stopPoll();
    }

    private KafkaConsumerRecords getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMPFKafkaMessageInternal(contextLogger)));
        List<ConsumerRecord> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords consumerRecords = new ConsumerRecords(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords records = new KafkaConsumerRecordsImpl(consumerRecords);
        KafkaConsumerRecords kafkaConsumerRecords = new KafkaConsumerRecords(records);
        return kafkaConsumerRecords;
    }

    private KafkaConsumerRecords getMockLargeKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMPFKafkaMessageInternalLargePayload(contextLogger)));
        List<ConsumerRecord> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords consumerRecords = new ConsumerRecords(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords records = new KafkaConsumerRecordsImpl(consumerRecords);
        KafkaConsumerRecords kafkaConsumerRecords = new KafkaConsumerRecords(records);
        return kafkaConsumerRecords;
    }

    private KafkaConsumerRecord getMockKafkaConsumerRecord() {
        return getMockKafkaConsumerRecords().recordAt(0);
    }

    private KafkaConsumerRecord getMockLargeKafkaConsumerRecord() {
        return getMockLargeKafkaConsumerRecords().recordAt(0);
    }

    @Test
    public void testBuildMPFMessageController() {
        PowerMockito.mockStatic(SolutionIdCache.class);
        String solutionId = "xyz";
        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isA(String.class),
                any(EventClient.class), any(ContextLogger.class)))
                .thenReturn(Try.success(solutionId));

        PowerMockito.when(SolutionIdCache.getSolutionId(isA(String.class), isA(String.class), isA(String.class),
                any(EventClientRx.class), any(ContextLogger.class)))
                .thenReturn(Single.just(solutionId));

        String processNetworkId = "TL_Network";
        String partnerNetworkNodeId = "TL_Partner_Network";
        String businessObjectTypeId = "TL_Network";
        String contextualOwner = "TL_Owner";

        ContextTestHelper.mockAWSClientRx();
        MessageInternal messageInternal = createMockDeciderMessageInternal(contextLogger);
        messageInternal.getDnpMessageHeaderInternal().setProcessNetworkId(processNetworkId);
        messageInternal.getDnpMessageHeaderInternal().setPartnerNetworkNodeId(partnerNetworkNodeId);
        messageInternal.getDnpMessageHeaderInternal().setBusinessObjectTypeId(businessObjectTypeId);
        messageInternal.getDnpMessageHeaderInternal().setContextualOwner(contextualOwner);

        var handler = new TLDeciderTest();
        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
                .withVertx(Vertx.vertx())
                .withModuleConfig(new JsonObject(moduleContext.getConfigMap()))
                .withModuleContext(moduleContext)
                .withMessageHandler(handler)
                .withScanRecord(createScanRecord(handler))
                .withLicensePlate(LICENSE_PLATE);
        TLMessageProcessor messageProcessor = new DeciderTestProcessor(messageProcessorBuilder,
                PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE) {

            @Override
            public Single<List<MessageInternal>> processMessage(MPFIntermidateMessage mpfIntermidateMessage) {
                return Single.just(mpfIntermidateMessage)
                        .flatMap(this::populateHeader)
                        .flatMap(this::populateLogger)
                        .flatMap(im -> buildTlContext(getBuilderType(), im))
                        .map(MPFIntermidateMessage::getContext)
                        .flatMap(context -> {
                            if (context.headers().message().processNetworkId().equals(processNetworkId)
                                    && context.headers().message().contextualOwner().equals(contextualOwner)
                                    && context.headers().message().partnerNetworkNodeId().equals(partnerNetworkNodeId)
                                    && context.headers().message().businessObjectTypeId().equals(businessObjectTypeId)) {
                                return Single.just(Lists.newArrayList(mpfIntermidateMessage.getMessageInternal()));
                            } else {
                                return Single.error(new AssertionError(
                                        "The message headers do not contain processNetworkId and contextualOwner"));
                            }
                        });
            }
        };

        mpfConsumer.buildMPFMessageController(messageInternal, messageProcessor)
                .doOnSuccess(controller -> {
                    MPFIntermidateMessage intermediateMessage =
                            Whitebox.getInternalState(controller, "inputIntermidateMessage");

                    TLContext tlContext = intermediateMessage.getContext();
                    // Test that the context was not built when the controller was created
                    assertThat(tlContext, is(nullValue()));

                })
                .flatMap(MPFMessageController::processMessage)
                .test()
                .assertNoErrors();
    }
}

