package com.tracelink.dnp.sdk.context.solution;

import com.google.common.cache.CacheStats;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Data;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Document;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.NetworkAdministrationQueryServiceAssociatesSolutionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Payload;
import com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient;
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
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.BASE_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.CUSTOMER_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.NO_SOLUTION_FOUND;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.COMPLETED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.IN_PROGRESS;
import static com.tracelink.dnp.sdk.context.solution.SolutionIdCache.getSolutionId;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.NOS_GET_SOLUTION_ID_FALLBACK;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({SolutionIdUtils.class, SolutionIdCache.class, NetworkAdminClient.class, FeatureToggleClient.class,
        TLRedisClientRegistry.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class SolutionIdCacheTest {
    private static final String SOLUTION_ID_BY_SERVICE = "solutionId_service";
    private static final String SOLUTION_ID_BY_PROCESS_NETWORK = "solutionId_processNetwork";
    private static final String SOLUTION_ID_BY_APPNAME_OWNER = "solutionId_appName_Owner";
    private static final String SERVICE_ID = "09ea9ce4-bd7d-4e95-8e1b-c98eabb7c2f2";
    private static final String APP_NAME_1 = "pim";
    private static final String OWNER_ID = "prometheus";
    private static final String PROCESS_NETWORK_ID = "12345";
    private static final String DATASPACE = "default";
    private CacheStats before;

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


    private DnpContextRx dnpContextRx;
    private Headers headers;
    private EventHeaders eventHeaders;
    private EventClientRx mockedEventClientRx;
    private EventClient mockedEventClient;
    private SolutionIdUtils solutionIdUtils;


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
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        headers = Mockito.mock(Headers.class);
        eventHeaders = Mockito.mock(EventHeaders.class);
        when(dnpContextRx.headers()).thenReturn(headers);
        when(headers.event()).thenReturn(eventHeaders);
        when(eventHeaders.dataSpace()).thenReturn(DATASPACE);

        mockedEventClientRx = Mockito.mock(EventClientRx.class); 
        mockedEventClient = Mockito.mock(EventClient.class);

        SolutionIdCache.initialize(dnpContextRx);




        // Mock NOS get solution id calls
        PowerMockito.mockStatic(NetworkAdminClient.class);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(anyString(), isA(EventClientRx.class), any()))
                .thenReturn(Single.just(SOLUTION_ID_BY_SERVICE));
        when(NetworkAdminClient.getSolutionIdUsingServiceId(anyString(), isA(EventClient.class), any()))
                .thenReturn(Try.success(SOLUTION_ID_BY_SERVICE));
        when(NetworkAdminClient.getSolutionId(anyString(), anyString(),  isA(EventClientRx.class), any()))
                .thenReturn(Single.just(SOLUTION_ID_BY_APPNAME_OWNER));
        when(NetworkAdminClient.getSolutionId(anyString(), anyString(),  isA(EventClient.class), any()))
                .thenReturn(Try.success(SOLUTION_ID_BY_APPNAME_OWNER));

        // Mock Feature Client
        PowerMockito.mockStatic(FeatureToggleClient.class);
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(false);

        // Mock Redis Client

        PowerMockito.mockStatic(TLRedisClientRegistry.class);
        TLRedisClientProvider provider = mock(TLRedisClientProvider.class);
        TLRedisClient redisClient = mock(TLRedisClient.class);

        when(TLRedisClientRegistry.getProvider())
                .thenReturn(provider);
        when(provider.getClient(any())).thenReturn(Single.just(redisClient));

        // Mock lib-admin-utils redis calls
        solutionIdUtils = mock(SolutionIdUtils.class);
        try {
            PowerMockito.whenNew(SolutionIdUtils.class)
                    .withArguments(redisClient)
                    .thenReturn(solutionIdUtils);
        } catch (Exception e) {
            e.printStackTrace();
        }
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.just(SOLUTION_ID_BY_SERVICE));
        when(solutionIdUtils.getSolutionIdFromProcessNetworkId(any(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.just(SOLUTION_ID_BY_PROCESS_NETWORK));
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.just(SOLUTION_ID_BY_APPNAME_OWNER));

    }

    private CacheStats getStats() {
        return SolutionIdCache.getStats().minus(before);
    }

    @Test
    public void nonKeyNotFoundErrorFromRedisNonRx() {
        when(solutionIdUtils.getSolutionIdFromProcessNetworkId(any(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                mockedEventClient, mockedContextLogger)
                .toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void nonKeyNotFoundErrorFromRedisRx() {
        when(solutionIdUtils.getSolutionIdFromProcessNetworkId(any(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingServiceIdNonRx() {
        getSolutionId(SERVICE_ID, mockedEventClient, mockedContextLogger)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                }).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingServiceIdRx() {
        getSolutionId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingProcessNetworkIdNonRx() {
        getSolutionId("", "", PROCESS_NETWORK_ID, mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingProcessNetworkIdRx() {
        getSolutionId("", "", PROCESS_NETWORK_ID, mockedEventClient, mockedContextLogger)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                }).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingAppNameOwnerIdNonRx() {
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                }).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingAppNameOwnerIdRx() {
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundThreeTimesNonRxCacheHitsAndMissesNonRx() {
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger))
                .onSuccess(id -> { // retrieved item that was just loaded to cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(1L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger))
                .onSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(2L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundThreeTimesNonRxCacheHitsAndMissesRx() {
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                            assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(0L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        })
                        .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, "",
                                mockedEventClientRx, mockedContextLogger))
                        .doOnSuccess(id -> { // retrieved item that was just loaded to cache
                            assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(1L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        })
                        .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, "",
                                mockedEventClientRx, mockedContextLogger))
                        .doOnSuccess(id -> { // retrieved another item not yet in cache
                            assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(2L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        })
                .test()
        .assertNoErrors();
    }

    @Test
    public void redisFoundBaseSolutionCorruptedNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundBaseSolutionCorruptedRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundNoSolutionFoundNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.just(NO_SOLUTION_FOUND));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundNoSolutionFoundRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.just(NO_SOLUTION_FOUND));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundPopulationInProgressNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(IN_PROGRESS.value()));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundPopulationInProgressRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(IN_PROGRESS.value()));
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressNoFallbackNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(false);
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .onSuccess(solutionId -> {
                    assertTrue(StringUtils.isEmpty(solutionId));
                }).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressNoFallbackRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(false);
        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(solutionId -> {
                    assertTrue(StringUtils.isEmpty(solutionId)); })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.success(SOLUTION_ID_BY_APPNAME_OWNER));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                }).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.just(SOLUTION_ID_BY_APPNAME_OWNER));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdNonRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId( eq(SERVICE_ID), isA(EventClient.class), any()))
                .thenReturn(Try.success(SOLUTION_ID_BY_SERVICE));

        getSolutionId(SERVICE_ID, mockedEventClient, mockedContextLogger)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L)); })
                .flatMap(ign ->  getSolutionId(SERVICE_ID, mockedEventClient, mockedContextLogger))
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(1L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L)); })
                .flatMap(ign ->  getSolutionId(SERVICE_ID, mockedEventClient, mockedContextLogger))
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(2L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L)); })
                .toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId( eq(SERVICE_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.just(SOLUTION_ID_BY_SERVICE));

        getSolutionId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(ign ->  getSolutionId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                        .doOnSuccess(id -> { // retrieved item not yet in cache
                            assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(1L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        }))
                .flatMap(ign ->  getSolutionId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                        .doOnSuccess(id -> { // retrieved item not yet in cache
                            assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(2L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        }))
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameErrorNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new InternalServerErrorException("Doesnt matter")));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameErrorRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new InternalServerErrorException("Doesnt matter")));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameEmptyNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.success(""));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameEmptyRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.just(""));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameSolutionIdExceptionNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new SolutionIdLookupException("error")));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackAppNameSolutionIdExceptionRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new SolutionIdLookupException("error")));

        getSolutionId(APP_NAME_1, OWNER_ID, "", mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdErrorNonRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new InternalServerErrorException("Doesnt matter")));

        getSolutionId(SERVICE_ID, mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdErrorRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new InternalServerErrorException("Doesnt matter")));

        getSolutionId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdEmptyNonRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClient.class), any()))
                .thenReturn(Try.success(""));

        getSolutionId(SERVICE_ID, mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdEmptyRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.just(""));

        getSolutionId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdSolutionIdExceptionNonRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new SolutionIdLookupException("error")));

        getSolutionId(SERVICE_ID, mockedEventClient, mockedContextLogger).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundNoPopulationInProgressFallbackServiceIdSolutionIdExceptionRx() {
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), anyString()))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(FeatureToggleClient.check(eq(NOS_GET_SOLUTION_ID_FALLBACK),
                eq(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK))), eq(dnpContextRx)))
                .thenReturn(true);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new SolutionIdLookupException("error")));

        getSolutionId(SERVICE_ID, mockedEventClientRx, mockedContextLogger)
                .test()
                .assertNoErrors();
    }
}