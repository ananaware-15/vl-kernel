package com.tracelink.dnp.sdk.database.worldview;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Filters;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.client.api.TLDBWriteBatch;
import com.tracelink.wv.client.api.TLDatabaseRx;
import com.tracelink.wv.client.database.TLDBWriteBatchImpl;
import com.tracelink.wv.common.internal.communication.DataWrapper;
import com.tracelink.wv.common.model.tcp.DbConfig;
import com.tracelink.wv.common.util.Guid;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({com.tracelink.dnp.sdk.utils.Schedulers.class})
public class TLDBDelegatorTest {

    private ContextLogger logger = DnpLoggerFactory.builder().createLogger("TLDBDelegatorTest");

    private Vertx vertx = Vertx.vertx();

    private final String APP_NAME = "TLDBDelegatorTest";
    private final String DATASPACE = "default";
    private final String DB_NAME = String.format("%s-%s-db", APP_NAME, DATASPACE);
    private DbConfig dbConfig;
    private DnpContextRx dnpContext = mock(DnpContextRx.class);
    private MemcachedClientRx memcachedClient = Mockito.mock(MemcachedClientRx.class);
    private TLDatabaseRx internalTLDB = spy(new TLDatabaseRxPositiveTestImp());
    private TLDBDelegator delegator;
    private TLDBClientRxCacheAdapter cacheAdapter = Mockito.mock(TLDBClientRxCacheAdapter.class);
    private com.tracelink.wv.client.result.ReadResult MOCKING_READ_RESULT = com.tracelink.wv.client.result.ReadResult
            .builder().addPrimaryKey(Guid.type1()).build();
    private com.tracelink.wv.client.result.ReadResult MOCKING_READ_RESULT2 = com.tracelink.wv.client.result.ReadResult
            .builder().addPrimaryKey(Guid.type1()).build();
    private final String WRITE_FOR_SAVE = ResourceUtils.loadResource("/data/cache/dnp-user-for-save.json");

    @Before
    public void before() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        String readResultAsJson = mapper.writeValueAsString(MOCKING_READ_RESULT);
        when(memcachedClient.get(any(String.class))).thenReturn(Single.just(readResultAsJson));
        when(cacheAdapter.getFromCache(any(Set.class))).thenReturn(Maybe.<List<WorldviewReadResultEntryImpl>>empty());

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
    public void getOneTest() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());
        WorldviewReadResultImpl impl = new WorldviewReadResultImpl(MOCKING_READ_RESULT);
        String key1 = MOCKING_READ_RESULT.getDocuments().get(0).primaryKey().get();

        Mockito.when(cacheAdapter.putToCache(any(List.class))).thenReturn(Single.just(MOCKING_READ_RESULT.getDocuments()));
        //create a captor to capture what got passed to the putToCache method
        ArgumentCaptor<List<ReadResultEntry>> putToCacheCaptor = ArgumentCaptor.forClass(List.class);

        Mockito.doReturn(Single.just(MOCKING_READ_RESULT)).when(internalTLDB).getOne(any(String.class),
                                                                                 any(com.tracelink.wv.common.model.context.ReadContext.class));

        //call the method under test
        Single<ReadResult> result = delegator.getOne(key1, readContextPack);
        result.test().assertNoErrors();

        //verify mocked methods were called
        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(key1));
        Mockito.verify(cacheAdapter, Mockito.times(1)).putToCache(putToCacheCaptor.capture());
        List<ReadResultEntry> argsPassed = putToCacheCaptor.getValue();
        assertEquals(1, argsPassed.size());
        for(ReadResultEntry rre: argsPassed) {
            assertTrue(Set.of(key1).contains(rre.primaryKey().get()));
        }
        Mockito.verify(internalTLDB, Mockito.times(1))
               .getOne(any(String.class), any(com.tracelink.wv.common.model.context.ReadContext.class));
    }

    @Test
    public void getManyTest_NoneInCache() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());


        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);

        Mockito.when(cacheAdapter.getFromCache(any(Set.class))).thenReturn(Maybe.empty());
        Mockito.when(cacheAdapter.putToCache(any(List.class))).thenReturn(Single.just(readResult.documents()));
        ArgumentCaptor<List<ReadResultEntry>> putToCacheCaptor = ArgumentCaptor.forClass(List.class);


        String key1 = readResult.documents().get(0).primaryKey().get();
        String key2 = readResult.documents().get(1).primaryKey().get();
        Single<ReadResult> result = delegator.getMany(List.of(key1, key2),
                                                      readContextPack);

        result.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(key1, key2));
        Mockito.verify(internalTLDB, Mockito.times(1)).getMany(eq(List.of(key1, key2)),
                                                               any(com.tracelink.wv.common.model.context.ReadContext.class));
        //verify we tried to add the 2 records to the cache...
        Mockito.verify(cacheAdapter, Mockito.times(1)).putToCache(putToCacheCaptor.capture());
        List<ReadResultEntry> argsPassed = putToCacheCaptor.getValue();
        assertEquals(2, argsPassed.size());
        for(ReadResultEntry rre: argsPassed) {
            assertTrue(Set.of(key1,key2).contains(rre.primaryKey().get()));
        }

    }

    @Test
    public void getManyTest_OneInCache() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());


        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);

        ReadResultEntry cachedEntry = readResult.documents().get(0);
        ReadResultEntry dbEntry = readResult.documents().get(1);

        Mockito.when(cacheAdapter.getFromCache(any(Set.class))).thenReturn(Maybe.just(List.of(cachedEntry)));
        Mockito.when(cacheAdapter.putToCache(any(List.class))).thenReturn(Single.just(List.of(dbEntry)));
        ArgumentCaptor<List<ReadResultEntry>> putToCacheCaptor = ArgumentCaptor.forClass(List.class);

        com.tracelink.wv.client.result.ReadResult mockReadResult =
                Mockito.mock(com.tracelink.wv.client.result.ReadResult.class);
        com.tracelink.wv.client.result.ReadResultEntry mockResultEntry =
                Mockito.mock(com.tracelink.wv.client.result.ReadResultEntry.class);

        Mockito.when(mockResultEntry.primaryKey()).thenReturn(dbEntry.primaryKey());
        Mockito.when(mockReadResult.getDocuments()).thenReturn(List.of(mockResultEntry));


        Mockito.doReturn(Single.just(mockReadResult)).when(internalTLDB).getMany(any(List.class),
                                                                    any(com.tracelink.wv.common.model.context.ReadContext.class));


        String cachedEntryKey = readResult.documents().get(0).primaryKey().get();
        String dbEntryKey = readResult.documents().get(1).primaryKey().get();
        Single<ReadResult> result = delegator.getMany(List.of(cachedEntryKey, dbEntryKey),
                                                      readContextPack);

        result.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(cachedEntryKey,dbEntryKey));
        Mockito.verify(internalTLDB, Mockito.times(1)).getMany(eq(List.of(dbEntryKey)),
                                                               any(com.tracelink.wv.common.model.context.ReadContext.class));
        //verify we tried to add 1 of the 2 records to the cache...
        Mockito.verify(cacheAdapter, Mockito.times(1)).putToCache(putToCacheCaptor.capture());
        List<ReadResultEntry> argsPassed = putToCacheCaptor.getValue();
        assertEquals(1, argsPassed.size());
        for(ReadResultEntry rre: argsPassed) {
            assertTrue(Set.of(dbEntryKey).contains(rre.primaryKey().get()));
        }

    }

    @Test
    public void getManyTest_BothInCache() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());


        ReadResult readResult = new WorldviewReadResultImpl(MOCKING_MULTIPLE_READ_RESULT);

        ReadResultEntry cachedEntry = readResult.documents().get(0);
        ReadResultEntry cachedEntry2 = readResult.documents().get(1);

        Mockito.when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        Mockito.when(cacheAdapter.getFromCache(any(Set.class))).thenReturn(Maybe.just(List.of(cachedEntry,
                                                                                              cachedEntry2)));
        Mockito.when(cacheAdapter.putToCache(any(List.class))).thenReturn(Single.just(List.of()));
        ArgumentCaptor<List<ReadResultEntry>> putToCacheCaptor = ArgumentCaptor.forClass(List.class);

        com.tracelink.wv.client.result.ReadResult mockReadResult =
                Mockito.mock(com.tracelink.wv.client.result.ReadResult.class);
        com.tracelink.wv.client.result.ReadResultEntry mockResultEntry =
                Mockito.mock(com.tracelink.wv.client.result.ReadResultEntry.class);

        String cachedEntryKey = readResult.documents().get(0).primaryKey().get();
        String cachedEntryKey2 = readResult.documents().get(1).primaryKey().get();
        Single<ReadResult> result = delegator.getMany(List.of(cachedEntryKey, cachedEntryKey2),
                                                      readContextPack);

        result.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(cachedEntryKey,cachedEntryKey2));
        Mockito.verify(internalTLDB, Mockito.times(0)).getMany(any(List.class),
                                                               any(com.tracelink.wv.common.model.context.ReadContext.class));

        //verify we tried to add 0 of the 2 records to the cache...
        Mockito.verify(cacheAdapter, Mockito.times(1)).putToCache(putToCacheCaptor.capture());
        List<ReadResultEntry> argsPassed = putToCacheCaptor.getValue();
        assertEquals(0, argsPassed.size());
    }

    @Test
    public void queryTest_NoneInCache() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());

        String schemaId = "wv:dnp-user-schema";
        String pagingInfo = null;
        Query query = Filters.query(Filters.equal(schemaId, "index-username", "sam"));
        query.setMaximumResults(5);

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

        Mockito.doReturn(Single.just(readResult)).when(internalTLDB).query(any(com.tracelink.wv.common.model.query.QueryWithScope.class),
                                                                                 any(com.tracelink.wv.common.model.context.ReadContext.class));
        Mockito.doReturn(Single.just(readResult)).when(internalTLDB).getMany(any(List.class),
                                                                           any(com.tracelink.wv.common.model.context.ReadContext.class));

        Mockito.when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        Mockito.when(cacheAdapter.getFromCache(any(Set.class))).thenReturn(Maybe.empty());
        Mockito.when(cacheAdapter.putToCache(any(List.class))).thenReturn(Single.just(List.of(readResultEntry, readResultEntry2)));
        ArgumentCaptor<List<ReadResultEntry>> putToCacheCaptor = ArgumentCaptor.forClass(List.class);

        Single<ReadResult> single = delegator.query(query, readContextPack);

        single.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(key1, key2));
        Mockito.verify(internalTLDB, Mockito.times(1)).query(any(com.tracelink.wv.common.model.query.Query.class),
                                                               any(com.tracelink.wv.common.model.context.ReadContext.class));
        //verify we tried to add the 2 records to the cache...
        Mockito.verify(cacheAdapter, Mockito.times(1)).putToCache(putToCacheCaptor.capture());
        List<ReadResultEntry> argsPassed = putToCacheCaptor.getValue();
        assertEquals(2, argsPassed.size());
        for(ReadResultEntry rre: argsPassed) {
            assertTrue(Set.of(key1,key2).contains(rre.primaryKey().get()));
        }

    }

    @Test
    public void queryTest_OneInCache() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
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

        WorldviewReadResultEntryImpl wvReadResultEntry = new WorldviewReadResultEntryImpl(readResultEntry);
        WorldviewReadResultEntryImpl wvReadResultEntry2 = new WorldviewReadResultEntryImpl(readResultEntry2);

        Mockito.when(readResult.getDocuments()).thenReturn(List.of(readResultEntry, readResultEntry2));

        String key1 = readResult.getDocuments().get(0).primaryKey().get();
        String key2 = readResult.getDocuments().get(1).primaryKey().get();

        Mockito.doReturn(Single.just(readResult)).when(internalTLDB).query(any(com.tracelink.wv.common.model.query.QueryWithScope.class),
                                                                           any(com.tracelink.wv.common.model.context.ReadContext.class));

        //return one of the 2 from the cache
        Mockito.when(cacheAdapter.getFromCache(Set.of(key1,key2))).thenReturn(Maybe.just(List.of(wvReadResultEntry)));
        Mockito.when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);

        //prepare second readResult (getMany) to simulate returning 1 record from the db
        com.tracelink.wv.client.result.ReadResult getManyReadResult =
                Mockito.mock(com.tracelink.wv.client.result.ReadResult.class);
        Mockito.when(getManyReadResult.getDocuments()).thenReturn(List.of(readResultEntry2));

        Mockito.doReturn(Single.just(getManyReadResult)).when(internalTLDB).getMany(any(List.class),
                                                                             any(com.tracelink.wv.common.model.context.ReadContext.class));

        //simulate putting 2nd item into the cache
        Mockito.when(cacheAdapter.putToCache(any(List.class))).thenReturn(Single.just(List.of(readResultEntry2)));
        ArgumentCaptor<List<ReadResultEntry>> putToCacheCaptor = ArgumentCaptor.forClass(List.class);

        Single<ReadResult> single = delegator.query(query, readContextPack);

        single.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(key1, key2));
        Mockito.verify(internalTLDB, Mockito.times(1)).query(any(com.tracelink.wv.common.model.query.Query.class),
                                                             any(com.tracelink.wv.common.model.context.ReadContext.class));
        //verify we tried to add the 2 records to the cache...
        Mockito.verify(cacheAdapter, Mockito.times(1)).putToCache(putToCacheCaptor.capture());
        List<ReadResultEntry> argsPassed = putToCacheCaptor.getValue();
        assertEquals(1, argsPassed.size());
        for(ReadResultEntry rre: argsPassed) {
            assertTrue(Set.of(key2).contains(rre.primaryKey().get()));
        }

    }

    @Test
    public void queryTest_BothInCache() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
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

        Mockito.doReturn(Single.just(readResult)).when(internalTLDB).query(any(com.tracelink.wv.common.model.query.QueryWithScope.class),
                                                                           any(com.tracelink.wv.common.model.context.ReadContext.class));

        //return both of the 2 from the cache
        WorldviewReadResultEntryImpl wvReadResultEntry = new WorldviewReadResultEntryImpl(readResultEntry);
        WorldviewReadResultEntryImpl wvReadResultEntry2 = new WorldviewReadResultEntryImpl(readResultEntry2);

        Mockito.when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);
        Mockito.when(cacheAdapter.getFromCache(Set.of(key1,key2))).thenReturn(Maybe.just(List.of(wvReadResultEntry,wvReadResultEntry2)));

        //prepare second readResult (getMany) to simulate returning empty ReadResult
        com.tracelink.wv.client.result.ReadResult getManyReadResult =
                Mockito.mock(com.tracelink.wv.client.result.ReadResult.class);
        Mockito.when(getManyReadResult.getDocuments()).thenReturn(List.of());

        Mockito.doReturn(Single.just(getManyReadResult)).when(internalTLDB).getMany(any(List.class),
                                                                                    any(com.tracelink.wv.common.model.context.ReadContext.class));

        //simulate putting no items into the cache
        Mockito.when(cacheAdapter.putToCache(any(List.class))).thenReturn(Single.just(List.of()));
        ArgumentCaptor<List<ReadResultEntry>> putToCacheCaptor = ArgumentCaptor.forClass(List.class);

        //now simulate the call to be tested
        Single<ReadResult> single = delegator.query(query, readContextPack);
        single.test().assertNoErrors();

        //now verify correct mocked calls were made
        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(key1, key2));
        Mockito.verify(internalTLDB, Mockito.times(1)).query(any(com.tracelink.wv.common.model.query.Query.class),
                                                             any(com.tracelink.wv.common.model.context.ReadContext.class));
        //verify we tried to add 0 records to the cache...
        Mockito.verify(cacheAdapter, Mockito.times(1)).putToCache(putToCacheCaptor.capture());
        List<ReadResultEntry> argsPassed = putToCacheCaptor.getValue();
        assertEquals(0, argsPassed.size());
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

        Mockito.doReturn(Single.just(readResult)).when(internalTLDB).query(any(com.tracelink.wv.common.model.query.QueryWithScope.class),
                                                                           any(com.tracelink.wv.common.model.context.ReadContext.class));

        //return neither of the 2 from the cache because keyOnly=true
        WorldviewReadResultEntryImpl wvReadResultEntry = new WorldviewReadResultEntryImpl(readResultEntry);
        WorldviewReadResultEntryImpl wvReadResultEntry2 = new WorldviewReadResultEntryImpl(readResultEntry2);

        Mockito.when(cacheAdapter.isDataCacheEnabled()).thenReturn(true);


        //now simulate the call to be tested
        Single<ReadResult> single = delegator.query(query, readContextPack);
        single.test().assertNoErrors();

        //now verify correct mocked calls were made
        //no-calls to the cache since keyOnly = true
        Mockito.verify(cacheAdapter, Mockito.times(0)).getFromCache(Set.of(key1, key2));
        Mockito.verify(cacheAdapter, Mockito.times(0)).putToCache(any(List.class));
        Mockito.verify(cacheAdapter, Mockito.times(0)).putToCache(any(WorldviewReadResultImpl.class));
        Mockito.verify(internalTLDB, Mockito.times(1)).query(any(com.tracelink.wv.common.model.query.Query.class),
                                                             any(com.tracelink.wv.common.model.context.ReadContext.class));
    }

    @Test
    public void saveOneTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        String key = randomKey();

        CacheInvalidator.Result cacheInvalidatorResult = Mockito.mock(CacheInvalidator.Result.class);

        Mockito.when(cacheAdapter.invalidateByKeys(any(List.class)))
               .thenReturn(Observable.just(cacheInvalidatorResult));
        String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",key);

        String keyToExpect = WvUtils.getEffectiveKey(jsonToSave);
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult = delegator.saveOne(jsonToSave,
                                                                                                                contextPack);
        writeResult.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(2)).invalidateByKeys(List.of(keyToExpect));
        Mockito.verify(internalTLDB, Mockito.times(1)).saveOne(eq(jsonToSave),
                                                              any(com.tracelink.wv.common.model.context.WriteContext.class));

    }

    @Test
    public void saveManyTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        String key = randomKey();

        List<CacheInvalidator.Result> cacheInvalidatorResults = new ArrayList<>();
        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 5;
        for(int i=1; i<=NUM_RECORDS; i++) {
            CacheInvalidator.Result cacheInvalidatorResult = Mockito.mock(CacheInvalidator.Result.class);
            Mockito.when(cacheInvalidatorResult.getEffectiveKey()).thenReturn("wv:abc#" + i);
            Mockito.when(cacheInvalidatorResult.getSuccess()).thenReturn(true);
            cacheInvalidatorResults.add(cacheInvalidatorResult);
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }
        Observable.fromArray(cacheInvalidatorResults);

        Mockito.when(cacheAdapter.invalidateByKeys(any(List.class))).thenReturn(Observable.fromArray(cacheInvalidatorResults));

        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult =
                delegator.saveMany(jsonsToSave, contextPack);
        writeResult.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(2)).invalidateByKeys(keysToSave);
        Mockito.verify(internalTLDB, Mockito.times(1)).saveMany(any(TLDBWriteBatch.class),
                                                               any(com.tracelink.wv.common.model.context.WriteContext.class));

    }

    @Test
    public void insertOneTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        List<CacheInvalidator.Result> cacheInvalidatorResults = new ArrayList<>();
        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 1;
        for(int i=1; i<=NUM_RECORDS; i++) {
            CacheInvalidator.Result cacheInvalidatorResult = Mockito.mock(CacheInvalidator.Result.class);
            Mockito.when(cacheInvalidatorResult.getEffectiveKey()).thenReturn("wv:abc#" + i);
            Mockito.when(cacheInvalidatorResult.getSuccess()).thenReturn(true);
            cacheInvalidatorResults.add(cacheInvalidatorResult);
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }
        Observable.fromArray(cacheInvalidatorResults);

        Mockito.when(cacheAdapter.invalidateByKeys(any(List.class))).thenReturn(Observable.fromArray(cacheInvalidatorResults));

        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult =
                delegator.insertOne(jsonsToSave.get(0), contextPack);
        writeResult.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(2)).invalidateByKeys(keysToSave);
        Mockito.verify(internalTLDB, Mockito.times(1)).insertOne(eq(jsonsToSave.get(0)),
                                                                 any(com.tracelink.wv.common.model.context.WriteContext.class));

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
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        String key = randomKey();

        List<CacheInvalidator.Result> cacheInvalidatorResults = new ArrayList<>();
        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 5;
        for(int i=1; i<=NUM_RECORDS; i++) {
            CacheInvalidator.Result cacheInvalidatorResult = Mockito.mock(CacheInvalidator.Result.class);
            Mockito.when(cacheInvalidatorResult.getEffectiveKey()).thenReturn("wv:abc#" + i);
            Mockito.when(cacheInvalidatorResult.getSuccess()).thenReturn(true);
            cacheInvalidatorResults.add(cacheInvalidatorResult);
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }
        Observable.fromArray(cacheInvalidatorResults);

        Mockito.when(cacheAdapter.invalidateByKeys(any(List.class))).thenReturn(Observable.fromArray(cacheInvalidatorResults));

        Single<com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult> writeResult =
                delegator.insertMany(jsonsToSave, contextPack);
        writeResult.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(2)).invalidateByKeys(keysToSave);
        Mockito.verify(internalTLDB, Mockito.times(1)).insertMany(eq(jsonsToSave),
                                                                  any(com.tracelink.wv.common.model.context.WriteContext.class));

    }



    @Test
    public void deleteManyTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        //prepare some data
        List<CacheInvalidator.Result> cacheInvalidatorResults = new ArrayList<>();
        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 5;
        for(int i=1; i<=NUM_RECORDS; i++) {
            CacheInvalidator.Result cacheInvalidatorResult = Mockito.mock(CacheInvalidator.Result.class);
            Mockito.when(cacheInvalidatorResult.getEffectiveKey()).thenReturn("wv:abc#" + i);
            Mockito.when(cacheInvalidatorResult.getSuccess()).thenReturn(true);
            cacheInvalidatorResults.add(cacheInvalidatorResult);
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }

        //mock external call results
        Mockito.when(cacheAdapter.invalidateByKeys(any(List.class))).thenReturn(Observable.fromArray(cacheInvalidatorResults));

        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult> writeResult =
                delegator.deleteMany(keysToSave, contextPack);
        writeResult.test().assertNoErrors();

        //verify calls that were made
        Mockito.verify(cacheAdapter, Mockito.times(2)).invalidateByKeys(keysToSave);
        Mockito.verify(internalTLDB, Mockito.times(1)).saveMany(any(TLDBWriteBatch.class),
                                                                  any(com.tracelink.wv.common.model.context.WriteContext.class));

    }

    @Test
    public void deleteOneTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        //prepare some data
        List<CacheInvalidator.Result> cacheInvalidatorResults = new ArrayList<>();
        List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        int NUM_RECORDS = 1;
        for(int i=1; i<=NUM_RECORDS; i++) {
            CacheInvalidator.Result cacheInvalidatorResult = Mockito.mock(CacheInvalidator.Result.class);
            Mockito.when(cacheInvalidatorResult.getEffectiveKey()).thenReturn("wv:abc#" + i);
            Mockito.when(cacheInvalidatorResult.getSuccess()).thenReturn(true);
            cacheInvalidatorResults.add(cacheInvalidatorResult);
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
        }

        //mock external call results
        Mockito.when(cacheAdapter.invalidateByKeys(any(List.class))).thenReturn(Observable.fromArray(cacheInvalidatorResults));

        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult> writeResult =
                delegator.deleteOne(keysToSave.get(0), contextPack);
        writeResult.test().assertNoErrors();

        //verify calls that were made
        Mockito.verify(cacheAdapter, Mockito.times(2)).invalidateByKeys(keysToSave);
        Mockito.verify(internalTLDB, Mockito.times(1)).deleteOne(eq(keysToSave.get(0)),
                                                                any(com.tracelink.wv.common.model.context.WriteContext.class));

    }

    @Test
    public void batchWriteTest() throws Exception {
        TLDBDelegator.WriteContextPack contextPack = new TLDBDelegator.WriteContextPack();
        // create context pack
        WriteContext writeContext = WriteContext.builder().setSkipVerChk(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setWriteContext(writeContext);
        // gen internal context
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);

        //prepare some data
        List<CacheInvalidator.Result> cacheInvalidatorResults = new ArrayList<>();
        //List<String> jsonsToSave = new ArrayList<>();
        List<String> keysToSave = new ArrayList<>();
        DataWrapper dataWrapperMock = Mockito.mock(DataWrapper.class);
        Map<String, DataWrapper> dataWrapperMap = new TreeMap<>();
        int NUM_RECORDS = 5;
        for(int i=1; i<=NUM_RECORDS; i++) {
            CacheInvalidator.Result cacheInvalidatorResult = Mockito.mock(CacheInvalidator.Result.class);
            Mockito.when(cacheInvalidatorResult.getEffectiveKey()).thenReturn("wv:abc#" + i);
            Mockito.when(cacheInvalidatorResult.getSuccess()).thenReturn(true);
            cacheInvalidatorResults.add(cacheInvalidatorResult);
            String jsonToSave = WRITE_FOR_SAVE.replace("ID_PLACEHOLDER",String.valueOf(i));
            //jsonsToSave.add(jsonToSave);
            keysToSave.add("wv:dnp-user-schema#" + String.valueOf(i));
            dataWrapperMap.put("wv:dnp-user-schema#" + String.valueOf(i),dataWrapperMock);
        }

        WriteBatchImpl writeBatch = Mockito.mock(WriteBatchImpl.class);
        TLDBWriteBatchImpl tldbWriteBatch = Mockito.mock(TLDBWriteBatchImpl.class);

        Mockito.when(tldbWriteBatch.getBatch()).thenReturn(dataWrapperMap);
        Mockito.when(writeBatch.toTLDBWriteBatch()).thenReturn(tldbWriteBatch);

        //mock external call results
        Mockito.when(cacheAdapter.invalidateByKeys(any(List.class)))
               .thenReturn(Observable.fromArray(cacheInvalidatorResults));

        //invoke the test
        Single<com.tracelink.dnp.api.context.worldview.tldb.result.BatchWriteResult> writeResult =
                delegator.batchWrite(writeBatch, contextPack);
        writeResult.test().assertNoErrors();

        //verify calls that were made
        Mockito.verify(cacheAdapter, Mockito.times(2)).invalidateByKeys(keysToSave);
        Mockito.verify(internalTLDB, Mockito.times(1))
               .saveMany(eq(tldbWriteBatch), any(com.tracelink.wv.common.model.context.WriteContext.class));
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
        com.tracelink.wv.common.model.context.ReadContext internalContext =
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
        com.tracelink.wv.common.model.context.WriteContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalWriteContext", contextPack);
        assertEquals(contextPack.getUserId(), internalContext.getUserId().get());
        assertEquals(contextPack.getOwnerId(), internalContext.getOwnerId().get());
        assertEquals(contextPack.getRequesterMemberships(), internalContext.getRequesterMemberships());
        assertEquals(contextPack.getContextLogger(), internalContext.getLogger());
        assertEquals(contextPack.getWriteContext().isSkipVerChk(), internalContext.isSkipVerChk());
    }
}
