package com.tracelink.dnp.sdk.networkadminclient;

import com.google.common.cache.CacheStats;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;

public class SolutionIdCacheTest {

    private static final String SOLUTION_ID = "xyz";
    private static final String APP_NAME_1 = "pim";
    private static final String APP_NAME_2 = "pie";
    private static final String APP_NAME_3 = "apt";
    private static final String APP_NAME_4 = "spi";
    private static final String OWNER_ID = "prometheus";
    private static final String PROCESS_NETWORK_ID = "12345";
    private static final NetworkAdministrationGetSolutionIdResponseV1 MOCKED_RESPONSE =
            new NetworkAdministrationGetSolutionIdResponseV1().withSolutionId(SOLUTION_ID);

    @BeforeClass
    public static void before() {
        System.setProperty("local", "false"); // cache is not utilized when running locally
        SolutionIdCache.clear();
    }

    @AfterClass
    public static void after() {
        SolutionIdCache.clear();
    }

    @Test
    public void testGetSolutionId() {
        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);

        // Test Non-RX logic
        EventClient mockedEventClient = Mockito.mock(EventClient.class);
        Mockito.when(mockedEventClient.send(isA(String.class), isA(String.class), any(), any()))
                .thenReturn(Try.success(MOCKED_RESPONSE));
        Single.fromCallable(() -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                                mockedEventClient, mockedContextLogger)
                    .onSuccess(id -> { // retrieved item not yet in cache
                        assertThat(id, is(SOLUTION_ID));
                        CacheStats cacheStats = SolutionIdCache.getStats();
                        assertThat(cacheStats.hitCount(), is(0L));
                        assertThat(cacheStats.missCount(), is(1L));
                        assertThat(SolutionIdCache.getSize(), is(1L));
                    })
                    .onSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                                   mockedEventClient, mockedContextLogger))
                    .onSuccess(id -> { // retrieved item that was just loaded to cache
                        assertThat(id, is(SOLUTION_ID));
                        CacheStats cacheStats = SolutionIdCache.getStats();
                        assertThat(cacheStats.hitCount(), is(1L));
                        assertThat(cacheStats.missCount(), is(1L));
                        assertThat(SolutionIdCache.getSize(), is(1L));
                    })
                    .onSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_2, OWNER_ID, PROCESS_NETWORK_ID,
                                                                   mockedEventClient, mockedContextLogger))
                    .onSuccess(id -> { // retrieved another item not yet in cache
                        assertThat(id, is(SOLUTION_ID));
                        CacheStats cacheStats = SolutionIdCache.getStats();
                        assertThat(cacheStats.hitCount(), is(1L));
                        assertThat(cacheStats.missCount(), is(2L));
                        assertThat(SolutionIdCache.getSize(), is(2L));
                    }))
                .test()
                .assertNoErrors();

        // Test RX logic
        EventClientRx mockedEventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(mockedEventClientRx.send(isA(String.class), isA(String.class), any(), any()))
                .thenReturn(Single.just(MOCKED_RESPONSE));
        SolutionIdCache.getSolutionId(APP_NAME_3, OWNER_ID, PROCESS_NETWORK_ID,
                                      mockedEventClientRx, mockedContextLogger)
                       .doOnSuccess(id -> { // retrieved item not yet in cache
                           assertThat(id, is(SOLUTION_ID));
                           CacheStats cacheStats = SolutionIdCache.getStats();
                           assertThat(cacheStats.hitCount(), is(1L));
                           assertThat(cacheStats.missCount(), is(3L));
                           assertThat(SolutionIdCache.getSize(), is(3L));
                       })
                       .test()
                       .assertNoErrors();

        SolutionIdCache.getSolutionId(APP_NAME_3, OWNER_ID, PROCESS_NETWORK_ID,
                                      mockedEventClientRx, mockedContextLogger)
                       .doOnSuccess(id -> { // retrieved item that was just loaded to cache
                           assertThat(id, is(SOLUTION_ID));
                           CacheStats cacheStats = SolutionIdCache.getStats();
                           assertThat(cacheStats.hitCount(), is(2L));
                           assertThat(cacheStats.missCount(), is(3L));
                           assertThat(SolutionIdCache.getSize(), is(3L));
                       })
                       .test()
                       .assertNoErrors();

        SolutionIdCache.getSolutionId(APP_NAME_4, OWNER_ID, PROCESS_NETWORK_ID,
                                      mockedEventClientRx, mockedContextLogger)
                       .doOnSuccess(id -> { // retrieved another item not yet in cache
                           assertThat(id, is(SOLUTION_ID));
                           CacheStats cacheStats = SolutionIdCache.getStats();
                           assertThat(cacheStats.hitCount(), is(2L));
                           assertThat(cacheStats.missCount(), is(4L));
                           assertThat(SolutionIdCache.getSize(), is(4L));
                       })
                       .test()
                       .assertNoErrors();
    }
}