package com.tracelink.dnp.sdk.database.worldview;

import com.fasterxml.jackson.core.JsonProcessingException;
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
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.worldview.CacheInvalidator;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.request.WriteBatchImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.utils.WvUtils;
import com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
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
import org.mockito.Mockito;
import org.powermock.reflect.Whitebox;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static com.tracelink.dnp.sdk.database.worldview.util.TLDatabaseRxPositiveTestImp.randomKey;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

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

    @Test
    public void getOneTest() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());
        String key = randomKey();

        WorldviewReadResultImpl impl = new WorldviewReadResultImpl(MOCKING_READ_RESULT);
        Mockito.when(cacheAdapter.putToCache(any(WorldviewReadResultImpl.class))).thenReturn(Single.just(impl));
        Single<ReadResult> result = delegator.getOne(key, readContextPack);
        ReadContext readContext = readContextPack.getReadContext();
        result.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(key));
        Mockito.verify(internalTLDB, Mockito.times(1))
               .getOne(any(String.class), any(com.tracelink.wv.common.model.context.ReadContext.class));
    }

    @Test
    public void getManyTest() {
        TLDBDelegator.ReadContextPack readContextPack = new TLDBDelegator.ReadContextPack()
                .setReadContext(mockReadContext())
                .setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class))
                .setOwnerId("prometheus")
                .setRequesterMemberships(Set.of())
                .setLinking(false)
                .setLinkingOff(Set.of());

        WorldviewReadResultImpl impl = new WorldviewReadResultImpl(MOCKING_READ_RESULT);
        WorldviewReadResultImpl impl2 = new WorldviewReadResultImpl(MOCKING_READ_RESULT2);

        //add a 2nd document to the Read Result - so we can test getting more than 1
        impl.documents().addAll(impl2.documents());

        Mockito.when(cacheAdapter.putToCache(any(WorldviewReadResultImpl.class))).thenReturn(Single.just(impl));


        String key1 = impl.documents().get(0).primaryKey().get();
        String key2 = impl.documents().get(1).primaryKey().get();
        Single<ReadResult> result = delegator.getMany(List.of(key1, key2),
                                                      readContextPack);

        result.test().assertNoErrors();

        Mockito.verify(cacheAdapter, Mockito.times(1)).getFromCache(Set.of(key1, key2));
        Mockito.verify(internalTLDB, Mockito.times(1)).getMany(eq(List.of(key1, key2)),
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
        ReadContext readContext = ReadContext.builder().setKeyOnly(true).build();
        contextPack.setOwnerId(Guid.type1());
        contextPack.setRequesterMemberships(Sets.newHashSet(Guid.type1(), Guid.type1()));
        contextPack.setContextLogger(DnpLoggerFactory.builder().createLogger(TLDBDelegatorTest.class));
        contextPack.setReadContext(readContext);
        // gen internal context
        com.tracelink.wv.common.model.context.ReadContext internalContext =
                Whitebox.invokeMethod(delegator, "genInternalReadContext", contextPack);
        assertEquals(contextPack.getOwnerId(), internalContext.getOwnerId().get());
        assertEquals(contextPack.getRequesterMemberships(), internalContext.getRequesterMemberships());
        assertEquals(contextPack.getContextLogger(), internalContext.getLogger());
        assertEquals(contextPack.getReadContext().isKeyOnly(), internalContext.isKeyOnly());
    }

    @Test
    public void writeContextTest() throws Exception {
        TLDBDelegator delegator = TLDBDelegator.builder().build();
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
        assertEquals(contextPack.getOwnerId(), internalContext.getOwnerId().get());
        assertEquals(contextPack.getRequesterMemberships(), internalContext.getRequesterMemberships());
        assertEquals(contextPack.getContextLogger(), internalContext.getLogger());
        assertEquals(contextPack.getWriteContext().isSkipVerChk(), internalContext.isSkipVerChk());
    }
}
