package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;

import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.reactivex.Single;


import org.apache.commons.collections4.MapUtils;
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


import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.BASE_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.CUSTOMER_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.NO_SOLUTION_FOUND;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.COMPLETED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.IN_PROGRESS;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({SolutionIdUtils.class, SolutionIdResolver.class,
        MapUtils.class, TLRedisClientRegistry.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class SolutionIdResolverTest {
    private static final String SOLUTION_ID_BY_SERVICE = "solutionId_service";
    private static final String SOLUTION_ID_BY_PROCESS_NETWORK = "solutionId_processNetwork";
    private static final String SOLUTION_ID_BY_APPNAME_OWNER = "solutionId_appName_Owner";
    private static final String SERVICE_ID = "09ea9ce4-bd7d-4e95-8e1b-c98eabb7c2f2";
    private static final String APP_NAME_1 = "pim";
    private static final String OWNER_ID = "prometheus";
    private static final String PROCESS_NETWORK_ID = "12345";
    private static final String DATASPACE = "default";

    private static final ContextLogger mockedContextLogger = UnitTestUtils.createUnitTestLogger(SolutionIdResolverTest.class);

    private DnpContextRx dnpContextRx;
    private DnpContext dnpContext;
    private ConfigurationClientImpl configurationClient;
    private Headers headers;
    private EventHeaders eventHeaders;
    private SolutionIdUtils solutionIdUtils;
    private SolutionIdResolver solutionIdResolver;


    @BeforeClass
    public static void before() {
        System.setProperty("local", "false");
    }


    @Before
    public void beforeTest() {
        dnpContextRx = Mockito.mock(DnpContextRx.class);
        dnpContext = Mockito.mock(DnpContext.class);
        headers = Mockito.mock(Headers.class);
        eventHeaders = Mockito.mock(EventHeaders.class);
        when(dnpContextRx.headers()).thenReturn(headers);
        when(dnpContext.headers()).thenReturn(headers);
        when(headers.event()).thenReturn(eventHeaders);
        when(eventHeaders.dataSpace()).thenReturn(DATASPACE);

        configurationClient = mock(ConfigurationClientImpl.class);

        when(dnpContext.configuration()).thenReturn(configurationClient);
        solutionIdResolver = new SolutionIdResolver(mockedContextLogger, false);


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
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(COMPLETED.value()));


    }

    @Test
    public void nonKeyNotFoundErrorFromRedisNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE)
                .test()
                .assertError(InternalServerErrorException.class);
    }

    @Test
    public void nonKeyNotFoundErrorFromRedisNonRxIgnoreTrue() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        solutionIdResolver = new SolutionIdResolver(mockedContextLogger, true);
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void nonKeyNotFoundErrorFromRedisRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new InternalServerErrorException("ErrorMessage doesn't matter!")));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE)
                .test()
                .assertError(InternalServerErrorException.class);
    }

    @Test
    public void KeyNotFoundErrorFromRedisRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new KeyNotFoundException("ErrorMessage doesn't matter!")));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingServiceIdNonRx() {
        solutionIdResolver.getSolutionId(SERVICE_ID, DATASPACE)
                .doOnSuccess(id ->  // retrieved item not yet in cache
                        assertThat(id, is(SOLUTION_ID_BY_SERVICE)))
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingServiceIdRx() {
        solutionIdResolver.getSolutionId(SERVICE_ID, DATASPACE)
                .doOnSuccess(id ->  // retrieved item not yet in cache
                        assertThat(id, is(SOLUTION_ID_BY_SERVICE))
                )
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingProcessNetworkIdNonRx() {
        solutionIdResolver.getSolutionId("", "", PROCESS_NETWORK_ID, DATASPACE)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingProcessNetworkIdRx() {
        solutionIdResolver.getSolutionId("", "", PROCESS_NETWORK_ID, DATASPACE)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_PROCESS_NETWORK));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingAppNameOwnerIdNonRx() {
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundValidSolutionIdUsingAppNameOwnerIdRx() {
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(SOLUTION_ID_BY_APPNAME_OWNER));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundBaseSolutionCorruptedNonRx() {

        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, "", "", DATASPACE)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundBaseSolutionCorruptedNonRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        solutionIdResolver = new SolutionIdResolver(mockedContextLogger, true);
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundBaseSolutionCorruptedRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundBaseSolutionCorruptedRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(BASE_SOLUTION_CORRUPTED));
        solutionIdResolver = new SolutionIdResolver(mockedContextLogger, true);
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedNonRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        solutionIdResolver = new SolutionIdResolver(mockedContextLogger, true);
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisFoundCustomerSolutionCorruptedRxIgnore() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(CUSTOMER_SOLUTION_CORRUPTED));
        solutionIdResolver = new SolutionIdResolver(mockedContextLogger, true);
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundNoSolutionFoundNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(NO_SOLUTION_FOUND));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisFoundNoSolutionFoundRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.just(NO_SOLUTION_FOUND));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertNoErrors();
    }

    @Test
    public void redisNoKeyFoundPopulationInProgressNonRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(IN_PROGRESS.value()));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisNoKeyFoundPopulationInProgressRx() {
        when(solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(any(), eq(APP_NAME_1), eq(OWNER_ID), eq(DATASPACE)))
                .thenReturn(Single.error(new KeyNotFoundException("Failed to find key")));
        when(solutionIdUtils.getPopulationStatus(any(), anyString()))
                .thenReturn(Single.just(IN_PROGRESS.value()));
        solutionIdResolver.getSolutionId(APP_NAME_1, OWNER_ID, SERVICE_ID, DATASPACE)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void redisMissingAllRedisKeyParameters() {
        solutionIdResolver.getSolutionId("", "", "", DATASPACE)
                .test()
                .assertError(SolutionIdLookupException.class);
    }

    @Test
    public void localSolutionIdTest() {
        System.setProperty("local", "true");
        solutionIdResolver.getSolutionId("", "", "", DATASPACE)
                .doOnSuccess(id -> { // retrieved item not yet in cache
                    assertThat(id, is(PropertiesUtils.getLocalSolutionId()));
                })
                .test()
                .assertNoErrors();
        System.setProperty("local", "false");
    }
}