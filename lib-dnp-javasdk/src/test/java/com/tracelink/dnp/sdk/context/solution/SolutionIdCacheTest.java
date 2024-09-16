package com.tracelink.dnp.sdk.context.solution;

import com.google.common.cache.CacheStats;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Data;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Document;
import com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionresponsev1.Payload;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.BASE_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.CUSTOMER_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.NO_SOLUTION_FOUND;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.COMPLETED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.IN_PROGRESS;
import static com.tracelink.dnp.sdk.context.solution.SolutionIdCache.getSolutionId;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.USE_REDIS_FOR_SOLUTION_ID_LOOKUP;
import static org.apache.logging.log4j.util.Strings.EMPTY;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({SolutionIdUtils.class, SolutionIdCache.class, NetworkAdminClient.class,
        MapUtils.class, TLRedisClientRegistry.class, FeatureToggleClient.class,
        S3ClientRxImpl.class, S3ClientImpl.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class SolutionIdCacheTest {
    private static final String SOLUTION_ID_BY_SERVICE = "solutionId_service";
    private static final String SOLUTION_ID_BY_PROCESS_NETWORK = "solutionId_processNetwork";
    private static final String SOLUTION_ID_BY_APPNAME_OWNER = "solutionId_appName_Owner";
    private static final String SOLUTION_ID_FROM_S3 = "solutionId_s3";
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

    private static DnpContextRxImpl dnpContextRx;
    private static DnpContextImpl dnpContext;
    private static ConfigurationClientImpl configurationClient;
    private static Headers headers;
    private static EventHeaders eventHeaders;
    private static EventClientRx mockedEventClientRx;
    private static EventClient mockedEventClient;
    private static SolutionIdUtils solutionIdUtils;
    private static WorldviewClientRx worldviewClientRx;
    private static WorldviewClient worldviewClient;
    private S3ClientRxImpl s3ClientRx;
    private S3ClientImpl s3Client;


    @BeforeClass
    public static void before() {
        System.setProperty("local", "false"); // cache is not utilized when running locally
        TestUtils.setupMicrometerMetrics();
    }

    @AfterClass
    public static void after() {
        SolutionIdCache.clear();
    }

    @Before
    public void beforeTest() {
        SolutionIdCache.clear();
        before = SolutionIdCache.getStats();
        dnpContextRx = Mockito.mock(DnpContextRxImpl.class);
        dnpContext = Mockito.mock(DnpContextImpl.class);
        headers = Mockito.mock(Headers.class);
        eventHeaders = Mockito.mock(EventHeaders.class);
        worldviewClientRx = Mockito.mock(WorldviewClientRx.class);
        worldviewClient = Mockito.mock(WorldviewClient.class);
        s3ClientRx = Mockito.mock(S3ClientRxImpl.class);
        s3Client = Mockito.mock(S3ClientImpl.class);

        when(dnpContextRx.headers()).thenReturn(headers);
        when(dnpContext.headers()).thenReturn(headers);
        when(headers.event()).thenReturn(eventHeaders);
        when(eventHeaders.dataSpace()).thenReturn(DATASPACE);

        when(dnpContext.log())
                .thenReturn(DnpLoggerFactory.builder().createLogger("SolutionIdCacheTest"));
        when(dnpContext.getS3NoPolicyClient(any(),any(),any(),any(),any(),anyBoolean()))
                .thenReturn(s3Client);
        when(dnpContextRx.log())
                .thenReturn(DnpLoggerFactory.builder().createLogger("SolutionIdCacheTest"));
        when(dnpContextRx.getS3NoPolicyClient(any(),any(),any(),any(),any(),anyBoolean()))
                .thenReturn(s3ClientRx);

        mockedEventClientRx = Mockito.mock(EventClientRx.class);
        mockedEventClient = Mockito.mock(EventClient.class);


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

        mockStatic(MapUtils.class);

        // Mock FeatureToggleClient
        mockStatic(FeatureToggleClient.class);

        configurationClient = mock(ConfigurationClientImpl.class);

        when(dnpContext.configuration()).thenReturn(configurationClient);

        SolutionIdCache.setStartupContextRx(dnpContextRx);
        SolutionIdCache.setStartupContext(dnpContext);
        DnpContextBuilder builder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withModuleContext(ModuleContext.builder().build())
                .withLogger(mockedContextLogger);
        SolutionIdCache.setBuilder(builder);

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
            PowerMockito.whenNew(SolutionIdUtils.class)
                    .withArguments(null)
                    .thenReturn(solutionIdUtils);
        } catch (Exception e) {
            e.printStackTrace();
        }
        // Use redis true, resolve processNetworksFalse
        updateRedisMockAndProcessNetworkMock(true, false, null);
        when(solutionIdUtils.getSolutionIdFromServiceId(any(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.just(SOLUTION_ID_BY_SERVICE));
        when(solutionIdUtils.getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.just(SOLUTION_ID_BY_PROCESS_NETWORK));
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), eq(DATASPACE)))
                .thenReturn(Single.just(SOLUTION_ID_BY_APPNAME_OWNER));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));
        when(solutionIdUtils.generateS3Key(anyString()))
                .thenCallRealMethod();
        try {
            PowerMockito.whenNew(S3ClientRxImpl.class)
                    .withAnyArguments()
                    .thenReturn(s3ClientRx);
            PowerMockito.whenNew(S3ClientImpl.class)
                    .withAnyArguments()
                    .thenReturn(s3Client);
            when(s3ClientRx.getUnmodeledObjectAsBytesForTargetApplication(any(), anyString(), anyString()))
                    .thenReturn(Maybe.just(SOLUTION_ID_FROM_S3.getBytes(StandardCharsets.UTF_8)));
            when(s3Client.getUnmodeledObjectAsBytesForTargetApplication(any(), anyString(), anyString()))
                    .thenReturn(Try.success(SOLUTION_ID_FROM_S3.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }


    }

    private CacheStats getStats() {
        return SolutionIdCache.getStats().minus(before);
    }

    @Test
    public void nonKeyNotFoundErrorFromRedisNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .test()
                .assertError(InternalServerErrorException.class);
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisErrorUseS3NonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClient, mockedContextLogger,  true)
                .toSingle()
                .doOnSuccess(id ->
                    assertThat(id, is(SOLUTION_ID_FROM_S3)))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisErrorUseS3Rx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClient, mockedContextLogger,  true)
                .toSingle()
                .doOnSuccess(id ->
                    assertThat(id, is(SOLUTION_ID_FROM_S3)))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisErrorUseS3NonRxError() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        when(s3Client.getUnmodeledObjectAsBytesForTargetApplication(any(), anyString(), anyString()))
                .thenReturn(Try.failure(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClient, mockedContextLogger,  true)
                .toSingle()
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisErrorUseS3RxError() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        when(s3ClientRx.getUnmodeledObjectAsBytesForTargetApplication(any(), anyString(), anyString()))
                .thenReturn(Maybe.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        when(worldviewClientRx.s3())
                .thenReturn(s3ClientRx);
        when(dnpContextRx.worldview())
                .thenReturn(worldviewClientRx);

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClientRx, mockedContextLogger,  true)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisErrorUseS3NonRxEmpty() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        when(s3Client.getUnmodeledObjectAsBytesForTargetApplication(eq(S3TypeEnum.DYNAMIC),
                eq("solutionId/" + APP_NAME_1), eq("network-administration")))
                .thenReturn(Try.success(EMPTY.getBytes(StandardCharsets.UTF_8)));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClient, mockedContextLogger,  true)
                .toSingle()
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisErrorUseS3RxEmpty() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));

        when(s3ClientRx.getUnmodeledObjectAsBytesForTargetApplication(eq(S3TypeEnum.DYNAMIC),
                eq("solutionId/" + APP_NAME_1), eq("network-administration")))
                .thenReturn(Maybe.empty());

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClientRx, mockedContextLogger,  true)
                .doOnSuccess(id -> assertThat(id, is(EMPTY)))
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void nonKeyNotFoundErrorFromRedisRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE,
                mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertError(InternalServerErrorException.class);
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisFoundValidSolutionIdUsingServiceIdNonRx() {
        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                }).toSingle()
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromServiceId(any(), anyString(), anyString());
    }

    @Test
    public void redisFoundValidSolutionIdUsingServiceIdRx() {
        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromServiceId(any(), anyString(), anyString());
    }

    @Test
    public void redisFoundValidSolutionIdUsingProcessNetworkIdNonRx() {
        updateRedisMockAndProcessNetworkMock(true, true, null);
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisFoundValidSolutionIdUsingProcessNetworkIdRx() {
        updateRedisMockAndProcessNetworkMock(true, true, null);
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                }).toSingle()
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisResolveProcessNetworkIdNotFoundNonRx() {
        updateRedisMockAndProcessNetworkMock(true, true, new KeyNotFoundException("Key not found"));
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisResolveProcessNetworkIdNotFoundAppNameSolutionIdRx() {
        updateRedisMockAndProcessNetworkMock(true, true, new KeyNotFoundException("Key not found"));
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisResolveProcessNetworkIdVirtualUseAppNameOwnerNonRx() {
        updateRedisMockAndProcessNetworkMock(true, true, null);
        getSolutionId(APP_NAME_1, OWNER_ID, "V1111-1111-1111-1111",
                DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
        verify(solutionIdUtils, times(0))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisResolveProcessNetworkIdVirtualUseAppNameOwnerRx() {
        updateRedisMockAndProcessNetworkMock(true, true, null);
        getSolutionId(APP_NAME_1, OWNER_ID, "V1111-1111-1111-1111",
                DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
        verify(solutionIdUtils, times(0))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisResolveProcessNetworkIdFailureNonRx() {
        updateRedisMockAndProcessNetworkMock(true, true, new InternalServerErrorException("Error"));
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .doOnError(err -> {
                    assertEquals("Failed to get solutionId by processNetworkId", err.getMessage());
                })
                .test()
                .awaitCount(1)
                .assertError(SolutionIdLookupException.class);

        verify(solutionIdUtils, times(1))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisResolveProcessNetworkIdFailureRx() {
        updateRedisMockAndProcessNetworkMock(true, true, new InternalServerErrorException("Error"));
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnError(err -> {
                    assertEquals("Failed to get solutionId by processNetworkId", err.getMessage());
                })
                .test()
                .awaitCount(1)
                .assertError(SolutionIdLookupException.class);
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisResolveProcessNetworkIdFailureServiceUnavailableRx() {
        Exception cause = new ServiceTemporaryUnavailableException("Error");
        updateRedisMockAndProcessNetworkMock(true, true, cause);
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .awaitCount(1)
                .assertError(ServiceTemporaryUnavailableException.class)
                .assertError(ex -> ex.getMessage().equals("Failed to get solutionId by processNetworkId"))
                .assertError(ex -> ex.getCause().equals(cause));
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisFoundValidSolutionIdUsingAppNameOwnerIdNonRx() {
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                }).toSingle()
                .test()
                .assertNoErrors();

        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisFoundValidSolutionIdUsingAppNameOwnerIdRx() {
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(1))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisFoundThreeTimesProcessNetworkIdThenAppNameOwnerTwoTimes() {
        updateRedisMockAndProcessNetworkMock(true, true, null);
        // Let's take a look at this...
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false))
                .onSuccess(id -> { // retrieved item that was just loaded to cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false))
                .onSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .flatMap(id -> {
                    updateRedisMockAndProcessNetworkMock(true, true, new KeyNotFoundException("not found"));
                    return getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false);
                })
                .onSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false))
                .onSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .toSingle()
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(2))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
        verify(solutionIdUtils, times(5))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisFoundThreeTimesProcessNetworkIdThenAppNameOwnerTwoTimesRx() {
        updateRedisMockAndProcessNetworkMock(true, true, null);
        // Let's take a look at this...
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false))
                .doOnSuccess(id -> { // retrieved item that was just loaded to cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false))
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .flatMap(id -> {
                    updateRedisMockAndProcessNetworkMock(true, true, new KeyNotFoundException("Not found"));
                    return getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false);
                })
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false))
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();

        verify(solutionIdUtils, times(2))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());

        verify(solutionIdUtils, times(5))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
    }

    @Test
    public void redisFoundBaseSolutionCorruptedNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY,EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundBaseSolutionCorruptedNonRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  true)
                .toSingle()
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundBaseSolutionCorruptedRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundBaseSolutionCorruptedRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  true)
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedNonRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  true)
                .toSingle()
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  true)
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundNoSolutionFoundNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(NO_SOLUTION_FOUND));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundNoSolutionFoundRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(NO_SOLUTION_FOUND));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(EMPTY));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundPopulationInProgressNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(IN_PROGRESS.value()));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundPopulationInProgressRx() {
         updateRedisMockAndProcessNetworkMock(true, false, null);
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(IN_PROGRESS.value()));
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void NoRedisS3SolutionIdFallbackTrue() {
        updateRedisMockAndProcessNetworkMock(false, false, null);
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  true)
                .onSuccess(id -> {
                    assertThat(id, is(SOLUTION_ID_FROM_S3));
                }).toSingle()
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(0))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
        verify(solutionIdUtils, times(0))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
        verify(solutionIdUtils, times(1))
                .generateS3Key(anyString());

    }

    @Test
    public void NoRedisS3SolutionIdFallbackTrueWithProcess() {
        updateRedisMockAndProcessNetworkMock(false, true, null);
        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  true)
                .onSuccess(id -> {
                    assertThat(id, is(SOLUTION_ID_FROM_S3));
                }).toSingle()
                .test()
                .assertNoErrors();
        verify(solutionIdUtils, times(0))
                .getSolutionIdFromAppNameAndOwnerId(any(), anyString(), anyString(), anyString());
        verify(solutionIdUtils, times(0))
                .getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString());
        verify(solutionIdUtils, times(1))
                .generateS3Key(anyString());

    }


    @Test
    public void NoRedisNOSAppNameNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false)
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
    public void NoRedisNOSAppNameRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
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
    public void NoRedisNOSServiceIdNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L)); })
                .flatMap(ign ->  getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClient, mockedContextLogger,  false))
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(1L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L)); })
                .flatMap(ign ->  getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClient, mockedContextLogger,  false))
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
    public void NoRedisNOSServiceIdRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(1L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(ign ->  getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                        .doOnSuccess(id -> { // retrieved item not yet in cache
                            assertThat(id, is(SOLUTION_ID_BY_SERVICE));
                            CacheStats cacheStats = getStats();
                            assertThat(cacheStats.hitCount(), is(1L));
                            assertThat(cacheStats.missCount(), is(1L));
                            assertThat(SolutionIdCache.getSize(), is(1L));
                        }))
                .flatMap(ign ->  getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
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
    //THIS ONE
    public void NoRedisNOSAppNameErrorNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new InternalServerErrorException("Doesnt matter")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false).toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void NoRedisNOSAppNameErrorRx() {

         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new InternalServerErrorException("Doesnt matter")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void NoRedisNOSAppNameEmptyNonRx() {

         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.success(""));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSAppNameEmptyRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.just(""));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSAppNameSolutionIdExceptionNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new SolutionIdLookupException("error")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSAppNameBadRequestExceptionNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new BadRequestException("error")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSAppNameSolutionIdExceptionRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new SolutionIdLookupException("error")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSAppNameBadRequestExceptionRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(eq(APP_NAME_1), eq(OWNER_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new BadRequestException("error")));

        getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSServiceIdErrorNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new InternalServerErrorException("Doesnt matter")));
        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClient, mockedContextLogger,  false).toSingle()
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void NoRedisNOSServiceIdErrorRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new InternalServerErrorException("Doesnt matter")));

        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void NoRedisNOSServiceIdEmptyNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClient.class), any()))
                .thenReturn(Try.success(""));

        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClient, mockedContextLogger,  false).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSServiceIdEmptyRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.just(""));

        getSolutionId(SERVICE_ID,  DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertNoErrors();
    }

    @Test
    public void NOSCacheKeyTestNonRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(anyString(), anyString(),  isA(EventClient.class), any()))
                .thenReturn(Try.success(SOLUTION_ID_BY_PROCESS_NETWORK));

        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false)
                .onSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(2L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false))
                .onSuccess(id -> { // retrieved item that was just loaded to cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(1L));
                    assertThat(cacheStats.missCount(), is(2L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false))
                .onSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(2L));
                    assertThat(cacheStats.missCount(), is(2L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> {
                    when(NetworkAdminClient.getSolutionId(anyString(), anyString(),  isA(EventClient.class), any()))
                            .thenReturn(Try.success(SOLUTION_ID_BY_APPNAME_OWNER));
                    return getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false);
                })
                .onSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(2L));
                    assertThat(cacheStats.missCount(), is(3L));
                    assertThat(SolutionIdCache.getSize(), is(2L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClient, mockedContextLogger,  false))
                .onSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(3L));
                    assertThat(cacheStats.missCount(), is(3L));
                    assertThat(SolutionIdCache.getSize(), is(2L));
                })
                .toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NOSCacheKeyTestRx() {
        updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionId(anyString(), anyString(),  isA(EventClientRx.class), any()))
                .thenReturn(Single.just(SOLUTION_ID_BY_PROCESS_NETWORK));

        getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(0L));
                    assertThat(cacheStats.missCount(), is(2L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false))
                .doOnSuccess(id -> { // retrieved item that was just loaded to cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(1L));
                    assertThat(cacheStats.missCount(), is(2L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false))
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(2L));
                    assertThat(cacheStats.missCount(), is(2L));
                    assertThat(SolutionIdCache.getSize(), is(1L));
                })
                .flatMap(id -> {
                    when(NetworkAdminClient.getSolutionId(anyString(), anyString(),  isA(EventClientRx.class), any()))
                            .thenReturn(Single.just(SOLUTION_ID_BY_APPNAME_OWNER));
                    return getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false);
                })
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(2L));
                    assertThat(cacheStats.missCount(), is(3L));
                    assertThat(SolutionIdCache.getSize(), is(2L));
                })
                .flatMap(id -> getSolutionId(APP_NAME_1, OWNER_ID, EMPTY, DATASPACE, mockedEventClientRx, mockedContextLogger,  false))
                .doOnSuccess(id -> { // retrieved another item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                    CacheStats cacheStats = getStats();
                    assertThat(cacheStats.hitCount(), is(3L));
                    assertThat(cacheStats.missCount(), is(3L));
                    assertThat(SolutionIdCache.getSize(), is(2L));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSServiceIdSolutionIdExceptionNonRx() {
        updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClient.class), any()))
                .thenReturn(Try.failure(new SolutionIdLookupException("error")));

        getSolutionId(SERVICE_ID, DATASPACE, mockedEventClient, mockedContextLogger,  false).toSingle()
                .test()
                .assertNoErrors();
    }

    @Test
    public void NoRedisNOSServiceIdSolutionIdExceptionRx() {
         updateRedisMockAndProcessNetworkMock(false, false, null);
        when(NetworkAdminClient.getSolutionIdUsingServiceId(eq(SERVICE_ID), isA(EventClientRx.class), any()))
                .thenReturn(Single.error(new SolutionIdLookupException("error")));
        getSolutionId(SERVICE_ID, DATASPACE, mockedEventClientRx, mockedContextLogger,  false)
                .test()
                .assertNoErrors();
    }

    // Test Helpers

    private void updateRedisMockAndProcessNetworkMock(boolean useRedis, boolean resolveProcessNetwork, Exception exception) {
        if (resolveProcessNetwork) {
            if (Objects.nonNull(exception)) {
                when(solutionIdUtils.getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString()))
                        .thenReturn(Single.error(exception));
            } else {
                when(solutionIdUtils.getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString()))
                        .thenReturn(Single.just(SOLUTION_ID_BY_PROCESS_NETWORK));
            }
            
        } else {
            when(solutionIdUtils.getSolutionIdFromProcessNetworkId(any(), anyString(), anyString(), anyString(), anyString()))
                    .thenReturn(Single.just(EMPTY));
        }
        PowerMockito.when(FeatureToggleClient.checkRx(eq(USE_REDIS_FOR_SOLUTION_ID_LOOKUP), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(Single.just(useRedis));

        when(MapUtils.getBoolean(any(), eq(USE_REDIS_FOR_SOLUTION_ID_LOOKUP), eq(true)))
                .thenReturn(useRedis);
    }

}