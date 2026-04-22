package com.tracelink.dnp.sdk.database.worldview;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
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
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.TLDBMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ReadResultEntryCache;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapterImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBDataLoader;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBQueryLoader;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import com.tracelink.wv.client.result.WriteResultEntry;
import com.tracelink.wv.utils.common.internal.communication.DataWrapper;
import com.tracelink.wv.utils.common.model.misc.Metadata;
import com.tracelink.wv.utils.common.model.tcp.DbConfig;
import com.tracelink.wv.utils.common.util.Guid;
import com.tracelink.wv.utils.security.RequestAccessControl;
import com.tracelink.wvcache.CacheException;
import com.tracelink.wvcache.LockAcquisitionException;
import com.tracelink.wvcache.rx.querycache.QueryCacheRequest;
import com.tracelink.wvcache.rx.querycache.QueryLoader;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.context.worldview.TLDBDelegator.DEFAULT_DELETE_MANY_LIMIT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_MULTIPLE_READ_RESULT;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT_FOR_QUERY;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.MOCKING_READ_RESULT_FOR_QUERY_COLLECTION;
import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKey;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class, TLDBDelegator.class, TLDBClientRxCacheAdapterImpl.class})
public class TLDBDelegatorTest {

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
    private TLDBMetricRegistry tldbMetricRegistry;
    private ModuleContext moduleContext;
    private TLDBDelegator.ReadContextPack readContextPack;
    private TLDBClientRxCacheAdapterImpl cacheAdapter = Mockito.mock(TLDBClientRxCacheAdapterImpl.class);
    private com.tracelink.wv.client.result.ReadResult MOCKING_READ_RESULT = com.tracelink.wv.client.result.ReadResult
            .builder().addPrimaryKey(Guid.type1()).build();
    private final String WRITE_FOR_SAVE = ResourceUtils.loadResource("/data/cache/dnp-user-for-save.json");

    @Before
    public void before() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new Jdk8Module());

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

        //add mock metric registry to avoid npe for getOne related tests
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        TestUtils.setupMicrometerMetrics();
        tldbMetricRegistry = new TLDBMetricRegistry(TLDBDelegator.class, moduleContext);
        Whitebox.setInternalState(delegator, "tldbMetricRegistry", tldbMetricRegistry);

        doReturn(spy(TransportClientRx.class)).when(dnpContext).transport();
        doReturn(spy(Headers.class)).when(dnpContext).headers();
        when(dnpContext.transport().events()).thenReturn(spy(EventClientRx.class));
        when(dnpContext.transport().messages()).thenReturn(spy(MessageClientRx.class));
        when(dnpContext.headers().event()).thenReturn(spy(EventHeaders.class));
        when(dnpContext.log()).thenReturn(logger);
        ConfigurationClient mockedConfigurationClient = mock(ConfigurationClient.class);
        when(mockedConfigurationClient.getValue(anyString(), any(), any())).thenReturn(true);
        when(dnpContext.configuration()).thenReturn(mockedConfigurationClient);

        readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());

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
    public void getOneTest() throws Exception {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        String key1 = MOCKING_READ_RESULT.getDocuments().get(0).primaryKey().get();
        WorldviewReadResultImpl wvReadResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT);

        when(cacheAdapter.getWithLoader(eq(key1),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(wvReadResult));


        Single<ReadResult> result = delegator.getOne(key1, readContextPack);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(eq(key1), any(TLDBDataLoader.class),
                any(ContextLogger.class), any(com.tracelink.wv.utils.common.model.context.ReadContext.class));

        //now try with cache disabled
        when(internalTLDB.getOne(anyString(), any(
                com.tracelink.wv.utils.common.model.context.ReadContext.class))).thenReturn(Single.just(MOCKING_READ_RESULT));

        when(cacheAdapter.isDataCacheEnabled()).thenReturn(false);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(eq(key1), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
        verify(internalTLDB).getOne(anyString(), any(
                com.tracelink.wv.utils.common.model.context.ReadContext.class));

        // test fallback strategy when memcache is not reachable
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.getWithLoader(anyString(), any(TLDBDataLoader.class), any(ContextLogger.class), any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.error(new CacheException(CacheException.Code.SERVER_UNREACHABLE, "server not reachable")));

        var delegatorSpy = PowerMockito.spy(delegator);
        delegatorSpy.getOne(key1, readContextPack).test().assertNoErrors();
        PowerMockito.verifyPrivate(delegatorSpy, times(1))
                .invoke("getOneWithDbOnly", any(TLDatabaseRx.class), any(String.class),
                        any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void getOneAfterTransactionWithCacheTest() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        String key1 = MOCKING_READ_RESULT.getDocuments().get(0).primaryKey().get();
        WorldviewReadResultImpl wvReadResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT);

        when(cacheAdapter.getWithLoader(eq(key1),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(wvReadResult));

        Single<ReadResult> result = delegator.getOneAfterTransaction(key1,0, readContextPack);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(eq(key1), any(TLDBDataLoader.class),
                any(ContextLogger.class), any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void getOneLatestWithCacheTest() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        String key1 = MOCKING_READ_RESULT.getDocuments().get(0).primaryKey().get();
        WorldviewReadResultImpl wvReadResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT);

        when(cacheAdapter.getWithLoader(eq(key1),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(wvReadResult));

        Single<ReadResult> result = delegator.getOneLatest(key1, readContextPack);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(eq(key1), any(TLDBDataLoader.class),
                any(ContextLogger.class), any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void getManyTest() throws Exception {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        when(cacheAdapter.getWithLoader(any(Set.class),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(MOCKING_MULTIPLE_READ_RESULT));

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);
        String key1 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(0).primaryKey().get();
        String key2 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(1).primaryKey().get();

        Single<ReadResult> result = delegator.getMany(List.of(key1,key2),
                                                      readContextPack);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(any(Set.class), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));

        //now try with cache disabled
        when(internalTLDB.getMany(any(List.class), any(
                com.tracelink.wv.utils.common.model.context.ReadContext.class))).thenReturn(Single.just(MOCKING_MULTIPLE_READ_RESULT));

        when(cacheAdapter.isDataCacheEnabled()).thenReturn(false);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(any(Set.class), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
        verify(internalTLDB).getMany(any(List.class), any(
                com.tracelink.wv.utils.common.model.context.ReadContext.class));

        // test fallback strategy when memcache is not reachable
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.getWithLoader(anySet(), any(TLDBDataLoader.class), any(ContextLogger.class), any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.error(new CacheException(CacheException.Code.SERVER_UNREACHABLE, "server not reachable")));

        var delegatorSpy = PowerMockito.spy(delegator);
        delegatorSpy.getMany(List.of(key1, key2), readContextPack).test().assertNoErrors();
        PowerMockito.verifyPrivate(delegatorSpy, times(1))
                .invoke("getManyWithDbOnly", any(TLDatabaseRx.class), any(List.class),
                        any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void getManyAfterTransaction() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        String key1 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(0).primaryKey().get();
        String key2 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(1).primaryKey().get();
        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);

        when(cacheAdapter.getWithLoader(any(Set.class),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(readResult));

        Single<ReadResult> result = delegator.getManyAfterTransaction(List.of(key1,key2), 0, readContextPack);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(any(Set.class), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void getManyLatestWithCacheTest() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        when(cacheAdapter.getWithLoader(any(Set.class),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(MOCKING_MULTIPLE_READ_RESULT));

        String key1 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(0).primaryKey().get();
        String key2 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(1).primaryKey().get();

        Single<ReadResult> result = delegator.getManyLatest(List.of(key1,key2), readContextPack);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(any(Set.class), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void getByIdAfterTransactionTest() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);

        String key1 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(0).primaryKey().get();
        String key2 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(1).primaryKey().get();
        when(cacheAdapter.getWithLoader(any(Set.class), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(readResult));

        Single<ReadResult> result = delegator.getByIdAfterTransaction(randomKey(), Set.of(key1, key2), 0, readContextPack);
        result.test().assertNoErrors();

        verify(cacheAdapter, times(1)).getWithLoader(any(Set.class), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void getManyTest_withEmptyKeyList() throws InterruptedException {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        when(cacheAdapter.getWithLoader(any(Set.class),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(MOCKING_MULTIPLE_READ_RESULT));

        Single<ReadResult> result = delegator.getMany(List.of(),
                readContextPack);

        TestObserver to = result.test();
        to.awaitTerminalEvent();
        to.assertError(t -> t instanceof com.tracelink.dnp.api.exceptions.ValidationException);

        verify(cacheAdapter, times(0)).getWithLoader(any(Set.class), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
        verify(internalTLDB, times(0)).getMany(any(List.class), any(
                com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void memcachedDelegateInitLockFailureShouldRetryable() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.getWithLoader(anySet(), any(TLDBDataLoader.class), any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.error(new LockAcquisitionException("Failed to obtain lock to init MemcachedClientDelegate")));

        String key1 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(0).primaryKey().get();
        String key2 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(1).primaryKey().get();

        TestObserver<ReadResult> testObserver = delegator.getMany(List.of(key1, key2), readContextPack).test();
        testObserver.awaitTerminalEvent();

        assertFalse("Expected an error but none was emitted", testObserver.errors().isEmpty());
        Throwable throwable = testObserver.errors().getFirst();
        assertTrue("Expected TLDBServerBusyException but got " + throwable.getClass().getName(),
                throwable instanceof TLDBServerBusyException);
    }

    @Test
    public void query_keysOnly_keyFormat_is_primary_key() throws Exception {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);
        String key1 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(0).primaryKey().get();
        String key2 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(1).primaryKey().get();

        when(cacheAdapter.getWithLoader(any(Set.class),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.just(readResult));

        com.tracelink.wv.client.result.ReadResult wvClientReadResult =
                mock(com.tracelink.wv.client.result.ReadResult.class);

        Mockito.doReturn(Single.just(wvClientReadResult))
               .when(internalTLDB)
               .query(any(com.tracelink.wv.utils.common.model.query.QueryWithScope.class),
                      any(com.tracelink.wv.utils.common.model.context.ReadContext.class));

        String schemaId = "wv:dnp-user-schema";
        String pagingInfo = null;
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setKeyFormat(Query.KeyFormat.OBJECT_ID);

        AtomicInteger queryCallCount = new AtomicInteger(0);
        Mockito.doAnswer(new Answer<Single<com.tracelink.wv.client.result.ReadResult>>() {
            @Override
            public Single<com.tracelink.wv.client.result.ReadResult> answer(final InvocationOnMock invocation) {
                queryCallCount.getAndIncrement();
                final Object[] args = invocation.getArguments();
                com.tracelink.wv.utils.common.model.query.Query q = (com.tracelink.wv.utils.common.model.query.Query) args[0];
                com.tracelink.wv.utils.common.model.context.ReadContext rc =
                        (com.tracelink.wv.utils.common.model.context.ReadContext) args[1];
                //ensure the query is being sent to DB with
                // the 3rd call will be from fall back logic
                if(queryCallCount.get() == 3) {
                    //  keysOnly == false and keyFormat == OBJECT_ID
                    assertFalse("did not expect keyOnly query, but it was", rc.isKeyOnly());
                    assertTrue("expected keyFormat==OBJECT_ID, but it wasnt",
                            q.getKeyFormat().equals(com.tracelink.wv.utils.common.model.query.Query.KeyFormat.OBJECT_ID));
                    return Single.just(wvClientReadResult);
                }
                else {
                    //  keysOnly == true and keyFormat == PRIMARY_KEY
                    assertTrue("expected keyOnly query, but it wasnt", rc.isKeyOnly());
                    assertTrue("expected keyFormat==PRIMARY_KEY, but it wasnt",
                            q.getKeyFormat().equals(com.tracelink.wv.utils.common.model.query.Query.KeyFormat.PRIMARY_KEY));
                    return Single.just(wvClientReadResult);
                }
            }
        }).when(internalTLDB).query(any(com.tracelink.wv.utils.common.model.query.Query.class),
                                         any(com.tracelink.wv.utils.common.model.context.ReadContext.class));

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of()));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
            System.out.println(r);
        }).doOnError(t -> t.printStackTrace())
              .test().assertNoErrors();


        verify(internalTLDB, times(1))
                .query(any(com.tracelink.wv.utils.common.model.query.QueryWithScope.class),
                                             any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
        verify(cacheAdapter, times(1)).getWithLoader(any(Set.class),any(TLDBDataLoader.class),any(ContextLogger.class),
                any(com.tracelink.wv.utils.common.model.context.ReadContext.class));

        // test fallback strategy when memcache is not reachable
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.getWithLoader(anySet(), any(TLDBDataLoader.class), any(ContextLogger.class), any(com.tracelink.wv.utils.common.model.context.ReadContext.class)))
                .thenReturn(Single.error(new CacheException(CacheException.Code.SERVER_UNREACHABLE, "server not reachable")));

        var delegatorSpy = PowerMockito.spy(delegator);
        delegatorSpy.query(query, readContextPack).test().assertNoErrors();
        // query will internally invoke queryWithDbOnly once to get all the pks
        // it should invoke again as fallback
        PowerMockito.verifyPrivate(delegatorSpy, times(2))
                .invoke("queryWithDbOnly", any(TLDatabaseRx.class), any(com.tracelink.wv.utils.common.model.query.QueryWithScope.class),
                        any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }


    @Test
    public void queryWithTrueQueryCacheTest() throws Exception {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);
        String key1 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(0).primaryKey().get();
        String key2 = MOCKING_MULTIPLE_READ_RESULT.getDocuments().get(1).primaryKey().get();

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                                             any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        com.tracelink.wv.client.result.ReadResult wvClientReadResult =
                mock(com.tracelink.wv.client.result.ReadResult.class);

        String schemaId = "wv:dnp-user-schema";
        String pagingInfo = null;
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
            System.out.println(r);
        }).doOnError(t -> t.printStackTrace())
              .test().assertNoErrors();

        verify(internalTLDB, times(1)).getScopeIndexesFromQuery(
                any(com.tracelink.dnp.api.context.worldview.tldb.query.Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID));
        verify(cacheAdapter, times(1)).getQueryWithLoader(
                any(QueryCacheRequest.class), any(TLDBQueryLoader.class), any(ContextLogger.class));
        verify(cacheAdapter, times(1)).getQueryWithLoader(
                any(QueryCacheRequest.class), any(TLDBQueryLoader.class), any(ContextLogger.class));

        // test fallback strategy when memcache is not reachable
        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class), any(QueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.error(new CacheException(CacheException.Code.SERVER_UNREACHABLE, "server not reachable")));

        var delegatorSpy = PowerMockito.spy(delegator);
        delegatorSpy.query(query, readContextPack).test().assertNoErrors();
        // query will internally invoke queryWithDbOnly once to get all the pks
        // it should invoke again as fallback
        PowerMockito.verifyPrivate(delegatorSpy, times(1))
                .invoke("queryWithDbOnly", any(TLDatabaseRx.class), any(com.tracelink.wv.utils.common.model.query.QueryWithScope.class),
                        any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void queryWithIncludeFieldsHavingNestedFields() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT_FOR_QUERY);

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        com.tracelink.wv.client.result.ReadResult wvClientReadResult =
                mock(com.tracelink.wv.client.result.ReadResult.class);

        String schemaId = "wv:dnp-user-schema";
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setIncludeFields(new String[]{"data/username", "data/base/city", "base/code", "dataVersion", "random"});

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
            Optional<String> res = r.documents().get(0).payload();
            System.out.println(res.get());
            String exe  = "{\"dataVersion\":1,\"data\":{\"username\":\"PENDING\"}}";
                    assertEquals(res.get(), exe);
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();

    }

    @Test
    public void queryWithIncludeFieldsForExactMatch() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT_FOR_QUERY);

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        com.tracelink.wv.client.result.ReadResult wvClientReadResult =
                mock(com.tracelink.wv.client.result.ReadResult.class);

        String schemaId = "wv:dnp-user-schema";
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setIncludeFields(new String[]{"data"});

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
                    Optional<String> res = r.documents().get(0).payload();
                    System.out.println(res.get());
                    String exe = "dataVersion";
                    assertFalse(res.get().contains(exe));
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();
    }

    @Test
    public void queryWithIncludeFieldsHavingNestedFieldsCollection() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT_FOR_QUERY_COLLECTION);

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        com.tracelink.wv.client.result.ReadResult wvClientReadResult =
                mock(com.tracelink.wv.client.result.ReadResult.class);

        String schemaId = "wv:dnp-user-schema";
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setIncludeFields(new String[]{"data/certifications/trainingDetails/instructors/expertiseAreas" });

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
                    Optional<String> res = r.documents().get(0).payload();
                    System.out.println(res.get());
                    String exe  = "{\"data\":{\"certifications\":[{\"trainingDetails\":{\"instructors\":[{\"expertiseAreas\":[\"CloudComputing\",\"AWS\",\"DevOps\"]},{\"expertiseAreas\":[\"Security\",\"Networking\"]}]}},{\"trainingDetails\":{\"instructors\":[{\"expertiseAreas\":[\"AWS\",\"DevOps\"]},{\"expertiseAreas\":[\"Security\"]}]}},{}]}}";
                    assertEquals(exe, res.get());
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();

    }

    @Test
    public void queryWithIncludeFieldsForEmptyDocs() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl();

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        String schemaId = "wv:dnp-user-schema";
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setIncludeFields(null);

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
                    assertTrue(r.documents().isEmpty());
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();

    }

    @Test
    public void queryWithIncludeFieldsAsNull() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT_FOR_QUERY);

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        String schemaId = "wv:dnp-user-schema";
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setIncludeFields(null);

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
                    Optional<String> res = r.documents().get(0).payload();
                    System.out.println(res);
                    String exe  = "{\"schemaId\":\"wv:dnp-user-schema\",\"schemaVersion\":1,\"dataVersion\":1,\"data\":{\"username\":\"PENDING\",\"age\":5},\"id\":\"xxx1\"}";
                    assertEquals(res.get(), exe);
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();

    }

    @Test
    public void queryWithIncludeFieldsAsEmpty() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT_FOR_QUERY);

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        String schemaId = "wv:dnp-user-schema";
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setIncludeFields(new String[]{});

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
                    Optional<String> res = r.documents().get(0).payload();
                    String exe  = "{\"schemaId\":\"wv:dnp-user-schema\",\"schemaVersion\":1,\"dataVersion\":1,\"data\":{\"username\":\"PENDING\",\"age\":5},\"id\":\"xxx1\"}";
                    assertEquals(res.get(), exe);
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();
    }

    @Test
    public void luceneQueryWithIncludeFieldsHavingNestedFields() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT_FOR_QUERY);

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        com.tracelink.wv.client.result.ReadResult wvClientReadResult =
                mock(com.tracelink.wv.client.result.ReadResult.class);

        String schemaId = "wv:dnp-user-schema";
        Term term = Filters.fts(schemaId, "index-lucene-username:\"sam\"");
        Query query = Filters.query(term);
        query.setMaximumResults(5);
        query.setIncludeFields(new String[]{"data/username", "data/base/city", "base/code", "dataVersion", "random"});

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
                    Optional<String> res = r.documents().get(0).payload();
                    System.out.println(res.get());
                    String exe  = "{\"dataVersion\":1,\"data\":{\"username\":\"PENDING\"}}";
                    assertEquals(res.get(), exe);
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();

    }

    @Test
    public void queryWithIncludeFieldsHavingID() {
        when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        when(cacheAdapter.isQueryCacheEnabled()).thenReturn(true);

        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_READ_RESULT_FOR_QUERY);

        when(cacheAdapter.getQueryWithLoader(any(QueryCacheRequest.class),
                any(TLDBQueryLoader.class), any(ContextLogger.class)))
                .thenReturn(Single.just(readResult));

        com.tracelink.wv.client.result.ReadResult wvClientReadResult =
                mock(com.tracelink.wv.client.result.ReadResult.class);

        String schemaId = "wv:dnp-user-schema";
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);
        query.setIncludeFields(new String[]{"id"});

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of(WvUtils.QUERY_SCOPE_SCHEMA_ID)));

        Single<ReadResult> result = delegator.query(query, readContextPack);
        result.doOnSuccess(r -> {
                    Optional<String> res = r.documents().get(0).payload();
                    System.out.println(res.get());
                    String exe  = "{\"schemaId\":\"wv:dnp-user-schema\",\"schemaVersion\":1,\"dataVersion\":1,\"data\":{\"username\":\"PENDING\",\"age\":5},\"id\":\"xxx1\"}";
                    assertEquals(res.get(), exe);
                }).doOnError(t -> t.printStackTrace())
                .test().assertNoErrors();

    }


    @Test
    public void queryTest_BothInCache_KeyOnly() {
        //use keyOnly mockReadContext...
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContextKeyOnly())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());

        String schemaId = "wv:dnp-user-schema";
        String pagingInfo = null;
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);

        //prepare first readResult (keyOnly query)
        com.tracelink.wv.client.result.ReadResult readResult =
                Mockito.mock(com.tracelink.wv.client.result.ReadResult.class);

        com.tracelink.wv.client.result.ReadResultEntry readResultEntry =
                Mockito.mock(com.tracelink.wv.client.result.ReadResultEntry.class);
        com.tracelink.wv.client.result.ReadResultEntry readResultEntry2 =
                Mockito.mock(com.tracelink.wv.client.result.ReadResultEntry.class);

        Mockito.when(readResultEntry.primaryKey()).thenReturn(Optional.of("1"));
        Mockito.when(readResultEntry2.primaryKey()).thenReturn(Optional.of("2"));

        Mockito.when(readResult.getDocuments()).thenReturn(List.of(readResultEntry, readResultEntry2));

        String key1 = readResult.getDocuments().get(0).primaryKey().get();
        String key2 = readResult.getDocuments().get(1).primaryKey().get();

        Mockito.doReturn(Single.just(readResult)).when(internalTLDB)
               .query(any(com.tracelink.wv.utils.common.model.query.QueryWithScope.class),
                      any(com.tracelink.wv.utils.common.model.context.ReadContext.class));

        //return neither of the 2 from the cache because keyOnly=true
        WorldviewReadResultEntryImpl wvReadResultEntry = new WorldviewReadResultEntryImpl(readResultEntry);
        WorldviewReadResultEntryImpl wvReadResultEntry2 = new WorldviewReadResultEntryImpl(readResultEntry2);

        Mockito.when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        when(internalTLDB.getScopeIndexesFromQuery(any(Query.class), eq(WvUtils.QUERY_SCOPE_SCHEMA_ID)))
                .thenReturn(Single.just(List.of()));

        //now simulate the call to be tested
        Single<ReadResult> single = delegator.query(query, readContextPack);
        single.test().assertNoErrors();

        //now verify correct mocked calls were made
        Mockito.verify(internalTLDB, Mockito.times(1)).query(any(com.tracelink.wv.utils.common.model.query.Query.class),
                                                             any(com.tracelink.wv.utils.common.model.context.ReadContext.class));
    }

    @Test
    public void saveOneTest() throws Exception {
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap())).thenReturn(Single.just(List.of()));

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        String key = randomKey();

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(TLDBWriteBatch.class), any( com.tracelink.wv.utils.common.model.context.WriteContext.class),anyMap()))
                .thenReturn(Single.just(mockBatchWriteResult));

        String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",key);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Map<String, String> idToOperationMap = new HashMap<>();
        String keyToExpect = WvUtils.getEffectiveKey(jsonToSave);
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult =
                delegator.saveOne(jsonToSave, contextPack, primaryKeyContextualOwnerIdMap,idToOperationMap,
                        new ReadResultEntryCache());
        writeResult.test().assertNoErrors();

        verify(internalTLDB, times(1)).saveMany(any(TLDBWriteBatch.class),
                any( com.tracelink.wv.utils.common.model.context.WriteContext.class),anyMap());

    }

    @Test
    public void saveManyTest() throws Exception {
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap())).thenReturn(Single.just(List.of()));

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        String key = randomKey();

        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 5;
        for(int i=1; i<=NUM_RECORDS; i++) {
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(TLDBWriteBatch.class), any( com.tracelink.wv.utils.common.model.context.WriteContext.class)))
                .thenReturn(Single.just(mockBatchWriteResult));
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult =
                delegator.saveMany(jsonsToSave, contextPack, primaryKeyContextualOwnerIdMap,
                        new ReadResultEntryCache());
        writeResult.test().assertNoErrors();

        verify(internalTLDB, times(1)).saveMany(any(TLDBWriteBatch.class),
                                                               any(com.tracelink.wv.utils.common.model.context.WriteContext.class));

    }

    @Test
    public void insertOneTest() throws Exception {
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap())).thenReturn(Single.just(List.of()));

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 1;
        for(int i=1; i<=NUM_RECORDS; i++) {

            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());

        when(internalTLDB.saveMany(any(TLDBWriteBatch.class), any( com.tracelink.wv.utils.common.model.context.WriteContext.class)))
                .thenReturn(Single.just(mockBatchWriteResult));
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult =
                delegator.insertOne(jsonsToSave.get(0), contextPack, primaryKeyContextualOwnerIdMap);
        writeResult.test().assertNoErrors();

        verify(internalTLDB, times(1)).getScopeIndexesFromPayload(anyString(), anyString(), anyMap());
        verify(internalTLDB, times(1)).saveMany(any(TLDBWriteBatch.class),
                any( com.tracelink.wv.utils.common.model.context.WriteContext.class));

    }


    @Test
    public void insertManyTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        String key = randomKey();

        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 2;
        for(int i=1; i<=NUM_RECORDS; i++) {
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap())).thenReturn(Single.just(List.of()));

        WorldviewBatchWriteResult mockBatchWriteResult = mock(WorldviewBatchWriteResult.class);
        WriteResultEntry mockRre1 = mock(WriteResultEntry.class);
        WriteResultEntry mockRre2 = mock(WriteResultEntry.class);
        when(mockBatchWriteResult.getDocuments()).thenReturn(List.of(mockRre1, mockRre2));

        when(mockRre1.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId(WvUtils.QUERY_SCOPE_SCHEMA_ID).build());
        when(mockRre2.getMetadata()).thenReturn(Metadata.builder().setDbTxId(1).setSchemaId("someOtherSchema").build());
        when(internalTLDB.saveMany(any(TLDBWriteBatch.class), any( com.tracelink.wv.utils.common.model.context.WriteContext.class)))
                .thenReturn(Single.just(mockBatchWriteResult));
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult =
                delegator.insertMany(jsonsToSave, contextPack, primaryKeyContextualOwnerIdMap);
        writeResult.test().assertNoErrors();

        verify(internalTLDB, times(2)).getScopeIndexesFromPayload(anyString(), anyString(), anyMap());
        verify(internalTLDB, times(1)).saveMany(any(TLDBWriteBatch.class),
                any( com.tracelink.wv.utils.common.model.context.WriteContext.class));

    }



    @Test
    public void deleteManyTest() throws Exception {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        //prepare some data
        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 5;
        for(int i=1; i<=NUM_RECORDS; i++) {
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult> writeResult =
                delegator.deleteMany(keysToSave, contextPack, primaryKeyContextualOwnerIdMap,
                        DEFAULT_DELETE_MANY_LIMIT);
        writeResult.test().assertNoErrors();

        verify(internalTLDB, times(1)).saveMany(any(TLDBWriteBatch.class),
                                                                  any(com.tracelink.wv.utils.common.model.context.WriteContext.class));

    }

    @Test
    public void deleteManyLimitTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        //prepare some data
        List<String> keysToDelete = new ArrayList<>();
        int NUM_RECORDS = TLDBDelegator.DEFAULT_DELETE_MANY_LIMIT + 1;
        for (int i = 1; i <= NUM_RECORDS; i++) {
            keysToDelete.add("wv:dnp-user-schema#" + i);
        }
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult> writeResult =
                delegator.deleteMany(keysToDelete, contextPack, primaryKeyContextualOwnerIdMap,
                        DEFAULT_DELETE_MANY_LIMIT);
        writeResult.test().assertError(error -> error.getMessage()
                .contains("invalid deleteMany request as number of unique pk's to delete exceeds set limit"));
    }

    @Test
    public void deleteOneTest() throws Exception {
        doReturn(Single.just(com.tracelink.wv.client.result.ReadResult.builder().build())).when(internalTLDB).getMany(any(),any());
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        //prepare some data
        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 1;
        for(int i=1; i<=NUM_RECORDS; i++) {
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult> writeResult =
                delegator.deleteOne(keysToSave.get(0), contextPack, primaryKeyContextualOwnerIdMap);
        writeResult.test().assertNoErrors();

        //verify calls that were made
        verify(internalTLDB, times(1)).saveMany(any(TLDBWriteBatch.class),
                any( com.tracelink.wv.utils.common.model.context.WriteContext.class));

    }

    @Test
    public void batchWriteTest() throws Exception {
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap())).thenReturn(Single.just(List.of()));

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        //List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        DataWrapper dataWrapperMock = Mockito.mock(DataWrapper.class);
        Map<String, DataWrapper> dataWrapperMap = new TreeMap<>();
        int NUM_RECORDS = 5;
        for(int i=1; i<=NUM_RECORDS; i++) {
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            //jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
            dataWrapperMap.put("wv:dnp-user-schema#" + String.valueOf(i),dataWrapperMock);
        }

        WriteBatchImpl writeBatch = Mockito.mock(WriteBatchImpl.class);
        TLDBWriteBatchImpl tldbWriteBatch = Mockito.mock(TLDBWriteBatchImpl.class);

        Mockito.when(tldbWriteBatch.getBatch()).thenReturn(dataWrapperMap);
        Mockito.when(writeBatch.toTLDBWriteBatch()).thenReturn(tldbWriteBatch);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult> writeResult =
                delegator.batchWrite(writeBatch, contextPack, primaryKeyContextualOwnerIdMap,
                        DEFAULT_DELETE_MANY_LIMIT, new ReadResultEntryCache());
       // writeResult.test().assertNoErrors();

        //verify calls that were made
//        verify(cacheAdapter, times(2)).invalidateByKeys(keysToSave);
//        verify(internalTLDB, times(1))
//               .saveMany(eq(tldbWriteBatch), any(com.tracelink.wv.utils.common.model.context.WriteContext.class));
    }


    @Test
    public void batchWriteDeleteOptionLimitTest() throws Exception {
        when(internalTLDB.getScopeIndexesFromPayload(anyString(), anyString(), anyMap())).thenReturn(Single.just(List.of()));

        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);

        DataWrapper dataWrapperMock = Mockito.mock(DataWrapper.class);
        Map<String, DataWrapper> dataWrapperMap = new TreeMap<>();
        PowerMockito.when(dataWrapperMock.isDeleted()).thenReturn(true);
        int NUM_RECORDS = TLDBDelegator.DEFAULT_DELETE_MANY_LIMIT + 1;
        for (int i = 1; i <= NUM_RECORDS; i++) {
            dataWrapperMap.put("wv:dnp-user-schema#" + i, dataWrapperMock);
        }
        WriteBatchImpl writeBatch = Mockito.mock(WriteBatchImpl.class);
        TLDBWriteBatchImpl tldbWriteBatch = Mockito.mock(TLDBWriteBatchImpl.class);
        Mockito.when(tldbWriteBatch.getBatch()).thenReturn(dataWrapperMap);
        Mockito.when(writeBatch.toTLDBWriteBatch()).thenReturn(tldbWriteBatch);
        Map<String, String> primaryKeyContextualOwnerIdMap = new HashMap<>();
        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult> writeResult =
                delegator.batchWrite(writeBatch, contextPack, primaryKeyContextualOwnerIdMap,
                        DEFAULT_DELETE_MANY_LIMIT, new ReadResultEntryCache());
        writeResult.test().assertError(error -> error.getMessage()
                .contains("invalid batchWrite request as number of unique pk's to delete exceeds set limit"));
    }

    @Test
    public void readContextTest() throws Exception {
        TLDBDelegator delegator = TLDBDelegator.builder().build();
        TLDBDelegator.ReadContextPack contextPack = new TLDBDelegator.ReadContextPack();
        // create context pack
        ReadContext readContext = ReadContext.builder().setKeyOnly(true).setLuceneFieldsOnly(true).build();
        contextPack.setUserId(Guid.type1());
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setReadContext(readContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.ReadContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalReadContext", contextPack);
        assertEquals(contextPack.getUserId(), internalContext.getUserId().get());
        assertEquals(contextPack.getOwnerId(), internalContext.getOwnerId().get());
        assertEquals(contextPack.getRequesterMemberships(), internalContext.getRequesterMemberships());
        assertEquals(contextPack.getContextLogger(), internalContext.getLogger());
        assertEquals(contextPack.getReadContext().isKeyOnly(), internalContext.isKeyOnly());
        assertEquals(contextPack.getReadContext().isLuceneFieldsOnly(), internalContext.isLuceneFieldsOnly());
        // test if keyOnly and luceneFieldsOnly are false by default
        ReadContext defaultReadContext = ReadContext.builder().build();
        assertFalse(defaultReadContext.isKeyOnly());
        assertFalse(defaultReadContext.isLuceneFieldsOnly());
    }

    @Test
    public void writeContextTest() throws Exception {
        TLDBDelegator delegator = TLDBDelegator.builder().build();
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setUserId(Guid.type1());
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.utils.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);
        assertEquals(contextPack.getUserId(), internalContext.getUserId().get());
        assertEquals(contextPack.getOwnerId(), internalContext.getOwnerId().get());
        assertEquals(contextPack.getRequesterMemberships(), internalContext.getRequesterMemberships());
        assertEquals(contextPack.getContextLogger(), internalContext.getLogger());
        assertEquals(contextPack.getWriteContext().isSkipVerChk(), internalContext.isSkipVerChk());
    }
}
