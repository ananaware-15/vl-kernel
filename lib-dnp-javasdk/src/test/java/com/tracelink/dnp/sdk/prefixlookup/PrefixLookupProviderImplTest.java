package com.tracelink.dnp.sdk.prefixlookup;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupProvider;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.vertx.reactivex.core.Vertx;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.Map;

public class PrefixLookupProviderImplTest {

    private static final String REGION_CONFIG_KEY = "region";
    private static final String OLYMPUS_ENV_NAME_KEY = "olympus";
    private static final String AWS_US_EAST_1 = "us-east-1";
    private static final String OLYMPUS_ENV_NAME = "olymtest04";

    @BeforeClass
    public static void beforeAll() {
        TestUtils.setupMicrometerMetrics();
    }

    @Test
    public void testGetManager() {
        Vertx vertx = Vertx.vertx();
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        Map<String, Object> configs = Map.of(
                REGION_CONFIG_KEY, AWS_US_EAST_1,
                OLYMPUS_ENV_NAME_KEY, OLYMPUS_ENV_NAME);

        PrefixLookupProvider provider = new PrefixLookupProviderImpl();
        provider.getManager(vertx, logger, configs)
                .test()
                .assertNoErrors();
    }
}
