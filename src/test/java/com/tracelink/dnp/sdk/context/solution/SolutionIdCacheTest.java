package com.tracelink.dnp.sdk.context.solution;
import com.google.common.cache.CacheStats;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidv1.NetworkAdministrationGetSolutionIdV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Data;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Document;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.NetworkAdministrationQueryServiceAssociatesSolutionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Payload;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;
import org.testcontainers.shaded.com.fasterxml.jackson.core.JsonProcessingException;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;
public class SolutionIdCacheTest {
    private static final String SOLUTION_ID = "abc";
    private static final String SOLUTION_ID_1 = "solutionId";
    private static final String SERVICE_ID = "09ea9ce4-bd7d-4e95-8e1b-c98eabb7c2f2";
    private static final String APP_NAME_1 = "pim";
    private static final String APP_NAME_2 = "pie";
    private static final String OWNER_ID = "prometheus";
    private static final String PROCESS_NETWORK_ID = "12345";
    private CacheStats before;
    private static final Triple<String,String,String> CACHE_TRIPLE = Triple.of("pim", "prometheus", "12345");
    private static final NetworkAdministrationGetSolutionIdResponseV1 MOCKED_RESPONSE =
            new NetworkAdministrationGetSolutionIdResponseV1().withSolutionId(SOLUTION_ID);
    private static final NetworkAdministrationQueryServiceAssociatesSolutionResponseV1 QUERY_MOCKED_RESPONSE =
            new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1().withDocuments(preparedDataForValidId());
    private static final NetworkAdministrationQueryServiceAssociatesSolutionResponseV1 QUERY_MOCKED_RESPONSE_1 =
            new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1().withDocuments(preparedDataForNullId());
    public static List<Document> preparedDataForValidId()
    {
        ArrayList<Document> testDocList=new ArrayList<>();
        Document testDoc = new Document();
        Payload payload = new Payload();
        Data data = new Data();
        data.setFromId("09ea9ce4-bd7d-4e95-8e1b-c98eabb7c2f2");
        data.setToId("solutionId");
        payload.setData(data);
        testDoc.setPayload(payload);
        testDocList.add(testDoc);
        return testDocList;
    }
    public static List<Document> preparedDataForNullId()
    {
        ArrayList<Document> testDocList=new ArrayList<>();
        Document testDoc = new Document();
        Payload payload = new Payload();
        Data data = new Data();
        data.setFromId("09ea9ce4-bd7d-4e95-8e1b-c98eabb7c2f2");
        data.setToId(null);
        payload.setData(data);
        testDoc.setPayload(payload);
        testDocList.add(testDoc);
        return testDocList;
    }
    @BeforeClass
    public static void before() {
        System.setProperty("local", "false"); // cache is not utilized when running locally
        SolutionIdCache.clear();
    }
    @AfterClass
    public static void after() {
        SolutionIdCache.clear();
    }
    @Before
    public void beforeTest(){
        SolutionIdCache.clear();
        before = SolutionIdCache.getStats();
    }
    private CacheStats getStats(){
        return SolutionIdCache.getStats().minus(before);
    }
    @Test
    public void testGetSolutionId() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class),
                        any(NetworkAdministrationGetSolutionIdV1.class), any(Class.class)))
                .thenReturn(Try.success(MOCKED_RESPONSE));
        Single.fromCallable(() -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClient, mockedContextLogger)
                        .onSuccess(id -> { // retrieved item not yet in cache
                            assertThat(id, is(SOLUTION_ID));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(0L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        })
                        .onSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClient, mockedContextLogger))
                        .onSuccess(id -> { // retrieved item that was just loaded to cache
                            assertThat(id, is(SOLUTION_ID));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(1L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        })
                        .onSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_2, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClient, mockedContextLogger))
                        .onSuccess(id -> { // retrieved another item not yet in cache
                            assertThat(id, is(SOLUTION_ID));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(1L));
                            assertThat(cacheStats.missCount(), is(2L));
                            assertThat(SolutionIdCache.getSize(), is(2L));
                        }))
                .test()
                .assertNoErrors();
    }
    @Test
    public void testSolutionIdUsingServiceId() throws JsonProcessingException {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        ObjectMapper mapper = new ObjectMapper();
        String encodedJson = mapper.writeValueAsString(QUERY_MOCKED_RESPONSE);
        SolutionIdCache.clear();
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(any(String.class),any(String.class),any(String.class))).thenReturn(Try.success(encodedJson));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID,mockedEventClient, mockedContextLogger,CACHE_TRIPLE)
                        .onSuccess(id -> assertThat(id, is(SOLUTION_ID_1))
                        ))
                .test()
                .assertNoErrors();
    }
    @Test
    public void testSolutionIdUsingServiceIdForNull() throws JsonProcessingException {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        ObjectMapper mapper = new ObjectMapper();
        String encodedJson = mapper.writeValueAsString(QUERY_MOCKED_RESPONSE_1);
        SolutionIdCache.clear();
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(any(String.class),any(String.class),any(String.class))).thenReturn(Try.success(encodedJson));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID,mockedEventClient, mockedContextLogger,CACHE_TRIPLE)
                        .onSuccess(id -> assertThat(id, is(nullValue()))
                        ))
                .test()
                .assertNoErrors();
    }
    @Test
    public void testSolutionIdUsingServiceIdForCache() throws JsonProcessingException {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        ObjectMapper mapper = new ObjectMapper();
        String encodedJson = mapper.writeValueAsString(QUERY_MOCKED_RESPONSE_1);
        SolutionIdCache.clear();
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(any(String.class),any(String.class),any(String.class))).thenReturn(Try.success(encodedJson));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID,mockedEventClient, mockedContextLogger,CACHE_TRIPLE)
                        .onSuccess(id -> {
                            assertThat(id, is(SOLUTION_ID_1));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(0L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        }))
                .test()
                .assertNoErrors();
    }
    @Test
    public void testSolutionIdUsingServiceIdRx() throws JsonProcessingException {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        ObjectMapper mapper = new ObjectMapper();
        String encodedJson = mapper.writeValueAsString(QUERY_MOCKED_RESPONSE);
        SolutionIdCache.clear();
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(any(String.class),any(String.class),any(String.class))).thenReturn(Single.just(encodedJson));
        SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID,mockedEventClientRx, mockedContextLogger,CACHE_TRIPLE)
                .doOnSuccess(id -> assertThat(id, is(SOLUTION_ID_1))
                )
                .test()
                .assertNoErrors();
    }
    @Test
    public void testSolutionIdUsingServiceIdRxForNull() throws JsonProcessingException {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        ObjectMapper mapper = new ObjectMapper();
        String encodedJson = mapper.writeValueAsString(QUERY_MOCKED_RESPONSE_1);
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(any(String.class),any(String.class),any(String.class))).thenReturn(Single.just(encodedJson));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID,mockedEventClientRx, mockedContextLogger,CACHE_TRIPLE)
                        .doOnSuccess(id -> assertThat(id, is(nullValue()))
                        ))
                .test()
                .assertNoErrors();
    }
    @Test
    public void testSolutionIdUsingServiceIdRxForCache() throws JsonProcessingException {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        ObjectMapper mapper = new ObjectMapper();
        String encodedJson = mapper.writeValueAsString(QUERY_MOCKED_RESPONSE_1);
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(any(String.class),any(String.class),any(String.class))).thenReturn(Single.just(encodedJson));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID,mockedEventClientRx, mockedContextLogger,CACHE_TRIPLE)
                        .doOnSuccess(id -> {
                            assertThat(id, is(SOLUTION_ID_1));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(0L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        }))
                .test()
                .assertNoErrors();
    }
}