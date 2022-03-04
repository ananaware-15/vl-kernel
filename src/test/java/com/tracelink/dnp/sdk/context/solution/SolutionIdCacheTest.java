package com.tracelink.dnp.sdk.context.solution;

import com.google.common.cache.CacheStats;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidv1.NetworkAdministrationGetSolutionIdV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Data;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Document;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.NetworkAdministrationQueryServiceAssociatesSolutionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Payload;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionv1.NetworkAdministrationQueryServiceAssociatesSolutionV1;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;


@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class SolutionIdCacheTest { //extends JavaTestBase {
    private static final String SOLUTION_ID = "abc";
    private static final String SOLUTION_ID_1 = "solutionId";
    private static final String SERVICE_ID = "09ea9ce4-bd7d-4e95-8e1b-c98eabb7c2f2";
    private static final String APP_NAME_1 = "pim";
    private static final String OWNER_ID = "prometheus";
    private static final String PROCESS_NETWORK_ID = "12345";
    private CacheStats before;
    private static final NetworkAdministrationGetSolutionIdResponseV1 MOCKED_RESPONSE =
            new NetworkAdministrationGetSolutionIdResponseV1().withSolutionId(SOLUTION_ID);
    private static final NetworkAdministrationQueryServiceAssociatesSolutionResponseV1 QUERY_MOCKED_RESPONSE =
            new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1().withDocuments(preparedDataForValidId());
    private static final NetworkAdministrationQueryServiceAssociatesSolutionResponseV1 QUERY_MOCKED_RESPONSE_1 =
            new NetworkAdministrationQueryServiceAssociatesSolutionResponseV1().withDocuments(preparedDataForNullId());
    private static final ContextLogger mockedContextLogger = UnitTestUtils.createUnitTestLogger(SolutionIdCacheTest.class);

    public static List<Document> preparedDataForValidId() {
        ArrayList<Document> testDocList = new ArrayList<>();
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

    public static List<Document> preparedDataForNullId() {
        ArrayList<Document> testDocList = new ArrayList<>();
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
    public void beforeTest() {
        SolutionIdCache.clear();
        before = SolutionIdCache.getStats();
    }

    private CacheStats getStats() {
        return SolutionIdCache.getStats().minus(before);
    }

    @Test
    public void testTryGetSolutionId() {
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
                                        mockedEventClient, mockedContextLogger)
                                .onSuccess(solId1 -> { // retrieved item that was just loaded to cache
                                    assertThat(id, is(SOLUTION_ID));
                                    CacheStats cacheStats = getStats();
                                    assertThat(cacheStats.hitCount(), is(1L));
                                    assertThat(cacheStats.missCount(), is(1L));
                                    assertThat(SolutionIdCache.getSize(), is(1L));
                                })
                                .onSuccess(solId2 -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                mockedEventClient, mockedContextLogger)
                                        .onSuccess(solutionId -> { // retrieved another item not yet in cache
                                            assertThat(id, is(SOLUTION_ID));
                                            CacheStats cacheStats = getStats();
                                            assertThat(cacheStats.hitCount(), is(2L));
                                            assertThat(cacheStats.missCount(), is(1L));
                                            assertThat(SolutionIdCache.getSize(), is(1L));
                                        })
                                )
                        )
                )
                .test()
                .assertNoErrors();
    }

    @Test
    public void testTryGetSolutionIdFailureTransient() {
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class),
                        any(NetworkAdministrationGetSolutionIdV1.class), any(Class.class)))
                .thenReturn(Try.failure(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        Single.fromCallable(() -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClient, mockedContextLogger)
                        .onFailure(ex -> {
                            SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                            mockedEventClient, mockedContextLogger)
                                    .onFailure(id -> {
                                        assertThat(id, is(StringUtils.EMPTY));
                                        CacheStats cacheStats = getStats();
                                        assertThat(cacheStats.hitCount(), is(0L));
                                        assertThat(cacheStats.missCount(), is(2L));
                                        assertThat(SolutionIdCache.getSize(), is(0L));
                                    }).andThen(() ->
                                            SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                            mockedEventClient, mockedContextLogger)
                                                    .onFailure(id -> {
                                                        assertThat(id, is(StringUtils.EMPTY));
                                                        CacheStats cacheStats = getStats();
                                                        assertThat(cacheStats.hitCount(), is(0L));
                                                        assertThat(cacheStats.missCount(), is(3L));
                                                        assertThat(SolutionIdCache.getSize(), is(0L));
                                                    })
                                    );
                        }))
                .test();
    }

    @Test
    public void testTryGetSolutionIdFailureNonTransient() {
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class),
                        any(NetworkAdministrationGetSolutionIdV1.class), any(Class.class)))
                .thenReturn(Try.failure(new BadRequestException("ResourceKey", Maps.newHashMap())));
        Single.fromCallable(() -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClient, mockedContextLogger)
                        .onFailure(ex -> {
                            SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                            mockedEventClient, mockedContextLogger)
                                    .onSuccess(id -> {
                                        assertThat(id, is(StringUtils.EMPTY));
                                        CacheStats cacheStats = getStats();
                                        System.out.println("assert1");
                                        assertThat(cacheStats.hitCount(), is(1L));
                                        System.out.println("assert2");
                                        assertThat(cacheStats.missCount(), is(1L));
                                        System.out.println("assert3");
                                        assertThat(SolutionIdCache.getSize(), is(1L));
                                    }).andThen(() ->
                                            SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                            mockedEventClient, mockedContextLogger)
                                                    .onSuccess(id -> {
                                                        assertThat(id, is(StringUtils.EMPTY));
                                                        System.out.println("assert4");
                                                        CacheStats cacheStats = getStats();
                                                        assertThat(cacheStats.hitCount(), is(2L));
                                                        System.out.println("assert5");
                                                        assertThat(cacheStats.missCount(), is(1L));
                                                        System.out.println("assert6");
                                                        assertThat(SolutionIdCache.getSize(), is(1L));
                                                    })
                                    );
                        }))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSingleGetSolutionId() {
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(isA(String.class), isA(String.class),
                        any(NetworkAdministrationGetSolutionIdV1.class), any(Class.class)))
                .thenReturn(Single.just(MOCKED_RESPONSE));

        Single.fromCallable(() -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClientRx, mockedContextLogger)
                        .doOnSuccess(id -> { // retrieved item not yet in cache
                            assertThat(id, is(SOLUTION_ID));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(0L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        })
                        .doOnSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClientRx, mockedContextLogger))
                        .doOnSuccess(id -> { // retrieved item that was just loaded to cache
                            assertThat(id, is(SOLUTION_ID));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(1L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        })
                        .doOnSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClientRx, mockedContextLogger))
                        .doOnSuccess(id -> { // retrieved another item not yet in cache
                            assertThat(id, is(SOLUTION_ID));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(2L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        }))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSingleGetSolutionIdFailureTransient() {
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(isA(String.class), isA(String.class),
                        any(NetworkAdministrationGetSolutionIdV1.class), any(Class.class)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                        mockedEventClientRx, mockedContextLogger)
                .doOnError(ex ->
                        SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, mockedEventClientRx, mockedContextLogger)
                                .doOnError(id -> { // should return empty on second call with cache hit as 1
                                    assertThat(id, is(StringUtils.EMPTY));
                                    CacheStats cacheStats = getStats();
                                    assertThat(cacheStats.hitCount(), is(0L));
                                    assertThat(cacheStats.missCount(), is(2L));
                                    assertThat(SolutionIdCache.getSize(), is(0L));
                                })
                                .doOnError(ign ->
                                        SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                        mockedEventClientRx, mockedContextLogger)
                                                .doOnError(id -> { //should return empty on third call with cache hit as 2
                                                    assertThat(id, is(StringUtils.EMPTY));
                                                    CacheStats cacheStats = getStats();
                                                    assertThat(cacheStats.hitCount(), is(0L));
                                                    assertThat(cacheStats.missCount(), is(3L));
                                                    assertThat(SolutionIdCache.getSize(), is(0L));
                                                })
                                )
                )
                .test()
                .assertError(InternalServerErrorException.class);
    }

    @Test
    public void testSingleGetSolutionIdFailureNonTransient() {
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(isA(String.class), isA(String.class),
                        any(NetworkAdministrationGetSolutionIdV1.class), any(Class.class)))
                .thenReturn(Single.error(new BadRequestException("ResourceKey", Maps.newHashMap())));
        SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                        mockedEventClientRx, mockedContextLogger)
                .doOnError(ex ->
                        SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, mockedEventClientRx, mockedContextLogger)
                                .doOnSuccess(id -> { // should return empty on second call with cache hit as 1
                                    assertThat(id, is(StringUtils.EMPTY));
                                    CacheStats cacheStats = getStats();
                                    assertThat(cacheStats.hitCount(), is(1L));
                                    assertThat(cacheStats.missCount(), is(1L));
                                    assertThat(SolutionIdCache.getSize(), is(1L));
                                })
                                .doOnSuccess(ign ->
                                        SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                        mockedEventClientRx, mockedContextLogger)
                                                .doOnSuccess(id -> { //should return empty on third call with cache hit as 2
                                                    assertThat(id, is(StringUtils.EMPTY));
                                                    CacheStats cacheStats = getStats();
                                                    assertThat(cacheStats.hitCount(), is(2L));
                                                    assertThat(cacheStats.missCount(), is(1L));
                                                    assertThat(SolutionIdCache.getSize(), is(1L));
                                                })
                                )
                )
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSolutionIdUsingServiceId() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        SolutionIdCache.clear();
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class),
                any(NetworkAdministrationQueryServiceAssociatesSolutionV1.class), any(Class.class))).thenReturn(Try.success(QUERY_MOCKED_RESPONSE));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID, mockedEventClient, mockedContextLogger)
                        .onSuccess(id ->
                                assertThat(id, is(SOLUTION_ID_1))
                        ))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSolutionIdUsingServiceIdForNull() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        SolutionIdCache.clear();
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class),
                any(NetworkAdministrationQueryServiceAssociatesSolutionV1.class), any(Class.class))).thenReturn(Try.success(QUERY_MOCKED_RESPONSE_1));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID, mockedEventClient, mockedContextLogger)
                        .onSuccess(id -> assertThat(id, is(nullValue()))
                        ))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSolutionIdUsingServiceIdForCache() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        SolutionIdCache.clear();
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class),
                any(NetworkAdministrationQueryServiceAssociatesSolutionV1.class), any(Class.class))).thenReturn(Try.success(QUERY_MOCKED_RESPONSE));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID, mockedEventClient, mockedContextLogger)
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
    public void testSolutionIdUsingServiceIdRx() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        SolutionIdCache.clear();
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(isA(String.class), isA(String.class),
                any(NetworkAdministrationQueryServiceAssociatesSolutionV1.class), any(Class.class))).thenReturn(Single.just(QUERY_MOCKED_RESPONSE));
        SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(id -> assertThat(id, is(SOLUTION_ID_1))
                )
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSolutionIdUsingServiceIdRxForNull() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(isA(String.class), isA(String.class),
                any(NetworkAdministrationQueryServiceAssociatesSolutionV1.class), any(Class.class))).thenReturn(Single.just(QUERY_MOCKED_RESPONSE_1));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                        .doOnSuccess(id -> assertThat(id, is(nullValue()))
                        ))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testSolutionIdUsingServiceIdRxForCache() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(isA(String.class), isA(String.class),
                any(NetworkAdministrationQueryServiceAssociatesSolutionV1.class), any(Class.class))).thenReturn(Single.just(QUERY_MOCKED_RESPONSE_1));
        Single.fromCallable(() -> SolutionIdCache.getSolutionIdForServiceId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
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