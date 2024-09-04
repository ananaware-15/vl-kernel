package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBDataLoader;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader;
import com.tracelink.dnp.sdk.context.worldview.utils.ContextUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.database.worldview.TLDBDelegatorTest;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.utils.common.internal.communication.DataWrapper;
import com.tracelink.wv.utils.common.model.misc.Metadata;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.cli.Argument;
import io.vertx.reactivex.core.Vertx;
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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_READ_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKey;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class TLDBDelegatorTrueQueryTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBDelegatorTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBDelegatorTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);
    private DbConfig dbConfig;
    private DnpContextRx dnpContext = mock(DnpContextRx.class);
    private MemcachedClientRxImpl memcachedClient = Mockito.mock(MemcachedClientRxImpl.class);
    private TLDatabaseRx internalTLDB = spy(new TLDatabaseRxPositiveTestImp());
    private TLDBDelegator delegator;
    private TLDBClientRxCacheAdapterImpl cacheAdapter = Mockito.mock(TLDBClientRxCacheAdapterImpl.class);
    private com.tracelink.wv.client.result.ReadResult MOCKING_READ_RESULT = com.tracelink.wv.client.result.ReadResult
            .builder().addPrimaryKey(Guid.type1()).build();
    private com.tracelink.wv.client.result.ReadResult MOCKING_READ_RESULT2 = com.tracelink.wv.client.result.ReadResult
            .builder().addPrimaryKey(Guid.type1()).build();
    private final String WRITE_FOR_SAVE = ResourceUtils.loadResource("/data/cache/dnp-user-for-save.json");

    @Before
    public void before() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        String readResultAsJson = mapper.writeValueAsString(MOCKING_READ_RESULT);
        when(memcachedClient.get(any(String.class))).thenReturn(Maybe.just(readResultAsJson));
        when(memcachedClient.getWithLoader(any(Set.class),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(RequestAccessControl.Builder.class)))
                .thenReturn(Single.just(Map.of()));

        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        
        dbConfig = DbConfig.builder()
                           .setAppName(APP_NAME)
                           .setDataspace(DATASPACE)
                           .setDbName(DB_NAME)
                           .build();

        delegator = TLDBDelegator.builder()
                                 .withVertx(vertx)
                                 .withDbName(dbConfig.getDbName())
                                 .withAppName(dbConfig.getAppName())
                                 .withDataspace(dbConfig.getDataspace())
                                 .withContextLogger(logger)
                                 .withCacheAdapter(cacheAdapter)
                                 .withModuleContext(ModuleContext.builder().build())
                                 .build();
        Whitebox.setInternalState(delegator, "internalDatabase", internalTLDB);

        doReturn(spy(TransportClientRx.class)).when(dnpContext).transport();
        doReturn(spy(Headers.class)).when(dnpContext).headers();
        when(dnpContext.transport().events()).thenReturn(spy(EventClientRx.class));
        when(dnpContext.transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(dnpContext.headers().event()).thenReturn(spy(EventHeaders.class));
        when(dnpContext.log()).thenReturn(logger);
        ConfigurationClient mockedConfigurationClient = mock(ConfigurationClient.class);
        when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(true);
        when(dnpContext.configuration()).thenReturn(mockedConfigurationClient);

        TestUtils.setupThreading();
    }

    @After
    public void after() {
        vertx.close();
    }

    public WriteContext mockWriteContext() {
        WriteContext writeContext = new WriteContext();
        Whitebox.setInternalState(writeContext, "skipVerChk", false);
        Whitebox.setInternalState(writeContext, "contextLogger", logger);
        return writeContext;
    }

    public ReadContext mockReadContext() {
        ReadContext readContext = new ReadContext();
        Whitebox.setInternalState(readContext, "keyOnly", false);
        Whitebox.setInternalState(readContext, "contextLogger", logger);
        return readContext;
    }

    public ReadContext mockReadContextKeyOnly() {
        ReadContext readContext = new ReadContext();
        Whitebox.setInternalState(readContext, "keyOnly", true);
        Whitebox.setInternalState(readContext, "contextLogger", logger);
        return readContext;
    }



    @Test
    public void saveOne_InvalidatesQueryScopes() {
        String scopeIndexes = "qc-scope#wv:dnp-user-schema:index-username:sam";
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap()))
                .thenReturn(Single.just(List.of(scopeIndexes)));

        when(cacheAdapter.invalidateByKeys(any()))
                .thenReturn(Observable.just(CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#50c06e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898")));
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        String DNP_USER_TO_INVALIDATE = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext = com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                .builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        TLDBDelegator spiedDelegator = spy(delegator);
        doNothing().when(spiedDelegator).recordRequestCount(any());
        doNothing().when(spiedDelegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class),any(Timer.Sample.class));
        WriteBatchImpl writeBatchImpl = mock(WriteBatchImpl.class);
        doReturn(writeBatchImpl).when(spiedDelegator).createWriteBatch();

        ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WriteOptions> captorOptions = ArgumentCaptor.forClass(WriteOptions.class);

        when(writeBatchImpl.save(any(List.class),
                                   any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.update(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.save(any(List.class))).thenReturn(Try.of(() -> writeBatchImpl));

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(), any(),anyMap())).thenReturn(Single.just(mockBatchWriteResult));
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String, String> idToOperationMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> saveSingle =
                spiedDelegator.saveOne(DNP_USER_TO_INVALIDATE, contextPack, primaryKeyContextualOwnerIdMap,idToOperationMap);

        //com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult writeResult = saveSingle.blockingGet();
        TestObserver<WriteResult> writeResult = saveSingle.test().assertNoErrors();

                //two calls, one before and one after saving payload to db
        verify(writeBatchImpl,times(1)).update(captor.capture(), captorOptions.capture());

        String qscopeObj = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
        "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:sam\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";

        List<List> actualArgs = captor.getAllValues();
        //call 1 {"schemaId":"system:tldbQueryScope","schemaVersion":1,"dataVersion":0,"id":"qc-scope#wv:dnp-user-schema:index-username:sam","objectType":"system:tldbQueryScope","data":{}}
        assertEquals(List.of(qscopeObj), actualArgs.get(0));
        //call 2
        assertEquals(List.of(qscopeObj), actualArgs.get(0));
    }

    @Test
    public void saveMany_InvalidatesQueryScopes() {
        String scopeIndex1 = "qc-scope#wv:dnp-user-schema:index-username:sam";
        String scopeIndex2 = "qc-scope#wv:dnp-user-schema:index-username:jay";
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap()))
                .thenReturn(Single.just(List.of(scopeIndex1, scopeIndex2)));

        when(cacheAdapter.invalidateByKeys(any()))
                .thenReturn(Observable.just(CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#50c06e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898"),
                                            CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#80006e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898")));
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        String DNP_USER_TO_INVALIDATE_1 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        String DNP_USER_TO_INVALIDATE_2 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate-2.json");
        List<String> usersToInvalidate = List.of(DNP_USER_TO_INVALIDATE_1, DNP_USER_TO_INVALIDATE_2);

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext = com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        TLDBDelegator spiedDelegator = spy(delegator);
        doNothing().when(spiedDelegator).recordRequestCount(any());
        doNothing().when(spiedDelegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class),any(Timer.Sample.class));
        WriteBatchImpl writeBatchImpl = mock(WriteBatchImpl.class);
        doReturn(writeBatchImpl).when(spiedDelegator).createWriteBatch();

        ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WriteOptions> captorOptions = ArgumentCaptor.forClass(WriteOptions.class);

        when(writeBatchImpl.save(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.update(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.save(any(List.class))).thenReturn(Try.of(() -> writeBatchImpl));

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(), any())).thenReturn(Single.just(mockBatchWriteResult));
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> saveSingle =
                spiedDelegator.saveMany(usersToInvalidate, contextPack, primaryKeyContextualOwnerIdMap);

        TestObserver<WriteResult> writeResult = saveSingle.test().assertNoErrors();

        //two calls, one before and one after saving payload to db
        verify(writeBatchImpl,times(1)).update(captor.capture(), captorOptions.capture());

        String qscopeObj1 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:sam\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";
        String qscopeObj2 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:jay\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";

        List<List> actualArgs = captor.getAllValues();
        //call 1
        assertEquals(List.of(qscopeObj1, qscopeObj2), actualArgs.get(0));
        //call 2
        assertEquals(List.of(qscopeObj1, qscopeObj2), actualArgs.get(0));
    }

    @Test
    public void insertOne_InvalidatesQueryScopes() {
        String scopeIndexes = "qc-scope#wv:dnp-user-schema:index-username:sam";
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap()))
                .thenReturn(Single.just(List.of(scopeIndexes)));

        when(cacheAdapter.invalidateByKeys(any()))
                .thenReturn(Observable.just(CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#50c06e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898")));
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        String DNP_USER_TO_INVALIDATE = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext = com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                .builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        TLDBDelegator spiedDelegator = spy(delegator);
        doNothing().when(spiedDelegator).recordRequestCount(any());
        doNothing().when(spiedDelegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class),any(Timer.Sample.class));
        WriteBatchImpl writeBatchImpl = mock(WriteBatchImpl.class);
        doReturn(writeBatchImpl).when(spiedDelegator).createWriteBatch();

        ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WriteOptions> captorOptions = ArgumentCaptor.forClass(WriteOptions.class);

        when(writeBatchImpl.save(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.update(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.create(any(List.class))).thenReturn(Try.of(() -> writeBatchImpl));

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(), any())).thenReturn(Single.just(mockBatchWriteResult));

        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> saveSingle =
                spiedDelegator.insertOne(DNP_USER_TO_INVALIDATE, contextPack, primaryKeyContextualOwnerIdMap);

        //com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult writeResult = saveSingle.blockingGet();
        TestObserver<WriteResult> writeResult = saveSingle.test().assertNoErrors();

        //two calls, one before and one after saving payload to db
        verify(writeBatchImpl,times(1)).update(captor.capture(), captorOptions.capture());

        String qscopeObj = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:sam\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";

        List<List> actualArgs = captor.getAllValues();
        //call 1
        assertEquals(List.of(qscopeObj), actualArgs.get(0));
        //call 2
        assertEquals(List.of(qscopeObj), actualArgs.get(0));
    }

    @Test
    public void insertMany_InvalidatesQueryScopes() {
        String scopeIndex1 = "qc-scope#wv:dnp-user-schema:index-username:sam";
        String scopeIndex2 = "qc-scope#wv:dnp-user-schema:index-username:jay";
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap()))
                .thenReturn(Single.just(List.of(scopeIndex1, scopeIndex2)));

        when(cacheAdapter.invalidateByKeys(any()))
                .thenReturn(Observable.just(CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#50c06e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898"),
                                            CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#80006e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898")));
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        String DNP_USER_TO_INVALIDATE_1 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        String DNP_USER_TO_INVALIDATE_2 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate-2.json");
        List<String> usersToInvalidate = List.of(DNP_USER_TO_INVALIDATE_1, DNP_USER_TO_INVALIDATE_2);

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext = com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        TLDBDelegator spiedDelegator = spy(delegator);

        WriteBatchImpl writeBatchImpl = mock(WriteBatchImpl.class);
        doReturn(writeBatchImpl).when(spiedDelegator).createWriteBatch();

        ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WriteOptions> captorOptions = ArgumentCaptor.forClass(WriteOptions.class);

        when(writeBatchImpl.save(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.update(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.create(any(List.class))).thenReturn(Try.of(() -> writeBatchImpl));
        doNothing().when(spiedDelegator).recordRequestCount(any());
        doNothing().when(spiedDelegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class),any(Timer.Sample.class));
        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(), any())).thenReturn(Single.just(mockBatchWriteResult));

        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> saveSingle =
                spiedDelegator.insertMany(usersToInvalidate, contextPack, primaryKeyContextualOwnerIdMap);

        TestObserver<WriteResult> writeResult = saveSingle.test().assertNoErrors();

        //two calls, one before and one after saving payload to db
        verify(writeBatchImpl,times(1)).update(captor.capture(), captorOptions.capture());

        String qscopeObj1 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:sam\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";
        String qscopeObj2 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:jay\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";

        List<List> actualArgs = captor.getAllValues();
        //call 1
        assertEquals(List.of(qscopeObj1, qscopeObj2), actualArgs.get(0));
        //call 2
        assertEquals(List.of(qscopeObj1, qscopeObj2), actualArgs.get(0));
    }

    @Test
    public void batchUpdate_InvalidatesQueryScopes() {
        String scopeIndex1 = "qc-scope#wv:dnp-user-schema:index-username:sam";
        String scopeIndex2 = "qc-scope#wv:dnp-user-schema:index-username:jay";
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap()))
                .thenReturn(Single.just(List.of(scopeIndex1, scopeIndex2)));

        when(cacheAdapter.invalidateByKeys(any()))
                .thenReturn(Observable.just(CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#50c06e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898"),
                                            CacheInvalidator.Result
                                                    .newInstance("wv:dnp-user-schema#80006e16-56c0-11eb-b848" +
                                                                         "-3772d23fb898")));
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        String DNP_USER_TO_INVALIDATE_1 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        String DNP_USER_TO_INVALIDATE_2 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate-2.json");
        List<String> usersToInvalidate = List.of(DNP_USER_TO_INVALIDATE_1, DNP_USER_TO_INVALIDATE_2);

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext = com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        TLDBDelegator spiedDelegator = spy(delegator);
        doNothing().when(spiedDelegator).recordRequestCount(any(TLDBMetricRegistry.TLDBMetricsEnum.class));
        doNothing().when(spiedDelegator).recordTimerMetricData(any(TLDBMetricRegistry.TLDBMetricsEnum.class),
                any(Timer.Sample.class));
        //create the primary batch object
        WriteBatch mainWriteBatch = new WriteBatchImpl(logger);
        mainWriteBatch.create(List.of(DNP_USER_TO_INVALIDATE_1));
        mainWriteBatch.update(List.of(DNP_USER_TO_INVALIDATE_2));

        WriteBatch spiedMainWriteBatch = spy(mainWriteBatch);

        //capture the arguments passed to the invalidation batch
        ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WriteOptions> captorOptions = ArgumentCaptor.forClass(WriteOptions.class);

        doReturn(Try.of(() -> spiedMainWriteBatch)).when(spiedMainWriteBatch).save(any(List.class), any(WriteOptions.class));
        doReturn(Try.of(() -> spiedMainWriteBatch)).when(spiedMainWriteBatch).update(any(List.class),
                any(WriteOptions.class));
        doReturn(Try.of(() -> spiedMainWriteBatch)).when(spiedMainWriteBatch).save(any(List.class));


        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(), any())).thenReturn(Single.just(mockBatchWriteResult));

        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<BatchWriteResult> saveSingle =
                spiedDelegator.batchWrite(spiedMainWriteBatch, contextPack, primaryKeyContextualOwnerIdMap);

        TestObserver<BatchWriteResult> writeResult = saveSingle.test().assertNoErrors();

        verify(internalTLDB, times(2)).getScopeIndexesFromPayload(anyString(), anyString(), anyMap());
        verify(spiedMainWriteBatch, times(1)).update(captor.capture(), captorOptions.capture());

        String qscopeObj1 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:sam\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";
        String qscopeObj2 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:jay\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";

        List<List> actualArgs = captor.getAllValues();
        assertEquals(List.of(qscopeObj1,qscopeObj2), actualArgs.get(0));
    }

    private List<String> mockedScopeIndexValues(String value) {
        return List.of("qc-scope#wv:dnp-user:index-username:" + value);
    }

    private List<String> mockedPayloads() {
        return List.of("payload_jay", "payload_sam");
    }



    @Test
    public void deleteOne_InvalidatesQueryScopes() {
        String DNP_USER_TO_INVALIDATE_1 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        String key1 = "wv:dnp-user-schema#50c06e16-56c0-11eb-b848-3772d23fb898";
        String scopeIndex1 = "qc-scope#wv:dnp-user-schema:index-username:sam";

        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap()))
                .thenReturn(Single.just(List.of(scopeIndex1)));

        when(cacheAdapter.invalidateByKeys(any()))
                .thenReturn(Observable.just(CacheInvalidator.Result.newInstance(key1)));

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext = com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder()
                .setSkipVerChk(true)
                .build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        TLDBDelegator spiedDelegator = spy(delegator);

        //create the batch that happens as part of invalidation
        WriteBatchImpl writeBatchImpl = mock(WriteBatchImpl.class);
        doReturn(writeBatchImpl).when(spiedDelegator).createWriteBatch();

        //capture the arguments passed to the invalidation batch
        ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WriteOptions> captorOptions = ArgumentCaptor.forClass(WriteOptions.class);

        when(writeBatchImpl.save(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.update(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.delete(any(List.class))).thenReturn(Try.of(() -> writeBatchImpl));

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(spiedDelegator.getDocumentsAsStrings(any(), anyList(), any(), any()))
                .thenReturn(Single.just(List.of(DNP_USER_TO_INVALIDATE_1)));

        when(internalTLDB.saveMany(any(), any())).thenReturn(Single.just(mockBatchWriteResult));
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult> saveSingle =
                spiedDelegator.deleteMany(List.of(DNP_USER_TO_INVALIDATE_1), contextPack, primaryKeyContextualOwnerIdMap);

        TestObserver<DeleteResult> writeResult = saveSingle.test().assertNoErrors();

        //two calls, one before and one after main batch update
        verify(writeBatchImpl,times(1)).update(captor.capture(), captorOptions.capture());

        String qscopeObj1 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:sam\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";


        List<List> actualArgs = captor.getAllValues();
        //call 1
        assertEquals(List.of(qscopeObj1), actualArgs.get(0));
    }

    @Test
    public void deleteMany_InvalidatesQueryScopes() {
        String DNP_USER_TO_INVALIDATE_1 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate.json");
        String DNP_USER_TO_INVALIDATE_2 = ResourceUtils.loadResource("/data/cache/dnp-user-to-invalidate-2.json");
        String key1 = "wv:dnp-user-schema#50c06e16-56c0-11eb-b848-3772d23fb898";
        String key2 = "wv:dnp-user-schema#80006e16-56c0-11eb-b848-3772d23fb898";
        String scopeIndex1 = "qc-scope#wv:dnp-user-schema:index-username:sam";
        String scopeIndex2 = "qc-scope#wv:dnp-user-schema:index-username:jay";

        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap()))
                .thenReturn(Single.just(List.of(scopeIndex1, scopeIndex2)));

        when(cacheAdapter.invalidateByKeys(any()))
                .thenReturn(Observable.just(CacheInvalidator.Result.newInstance(key1),
                                            CacheInvalidator.Result.newInstance(key2)));

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext
                writeContext = com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext.builder()
                                                                                                .setSkipVerChk(true)
                                                                                                .build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        TLDBDelegator spiedDelegator = spy(delegator);

        //create the batch that happens as part of invalidation
        WriteBatchImpl writeBatchImpl = mock(WriteBatchImpl.class);
        doReturn(writeBatchImpl).when(spiedDelegator).createWriteBatch();

        //capture the arguments passed to the invalidation batch
        ArgumentCaptor<List> captor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WriteOptions> captorOptions = ArgumentCaptor.forClass(WriteOptions.class);

        when(writeBatchImpl.save(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.update(any(List.class),
                any(WriteOptions.class))).thenReturn(Try.of(() -> writeBatchImpl));
        when(writeBatchImpl.delete(any(List.class))).thenReturn(Try.of(() -> writeBatchImpl));

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(spiedDelegator.getDocumentsAsStrings(any(), anyList(), any(), any()))
                .thenReturn(Single.just(List.of(DNP_USER_TO_INVALIDATE_1, DNP_USER_TO_INVALIDATE_2)));

        when(internalTLDB.saveMany(any(), any())).thenReturn(Single.just(mockBatchWriteResult));
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult> saveSingle =
                spiedDelegator.deleteMany(List.of(DNP_USER_TO_INVALIDATE_1,
                                                  DNP_USER_TO_INVALIDATE_2), contextPack, primaryKeyContextualOwnerIdMap);

        TestObserver<DeleteResult> writeResult = saveSingle.test().assertNoErrors();

        //two calls, one before and one after main batch update
        verify(writeBatchImpl,times(1)).update(captor.capture(), captorOptions.capture());

        String qscopeObj1 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:sam\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";
        String qscopeObj2 = "{\"schemaId\":\"system:tldbQueryScope\",\"schemaVersion\":1," +
                "\"dataVersion\":0,\"id\":\"qc-scope#wv:dnp-user-schema:index-username:jay\",\"objectType\":\"system:tldbQueryScope\",\"data\":{}}";

        List<List> actualArgs = captor.getAllValues();
        //call 1
        assertEquals(List.of(qscopeObj1, qscopeObj2), actualArgs.get(0));
        //call 2
        assertEquals(List.of(qscopeObj1, qscopeObj2), actualArgs.get(0));
    }
}
