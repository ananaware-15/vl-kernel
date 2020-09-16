package com.tracelink.dnp.sdk.authzclient;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import io.vertx.reactivex.core.Vertx;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;

import java.util.List;

import static org.junit.Assert.assertEquals;

public class PolicyUtilsTest {

    @Test
    public void testSortAvailablePolicies() {
        List<String> policies = Lists.newArrayList(
                "system.aaa",
                "application.aaa"
        );
        ContextLogger logger  = PowerMockito.mock(ContextLogger.class);
        TLOpaClient opaClient = new TLOpaClient(Vertx.vertx());
        opaClient.init();
        PolicyUtils policyUtils = new PolicyUtils(opaClient,logger);
        policies = policyUtils.sortAvailablePolicies(policies);

        List<String> sortedPolicies = Lists.newArrayList(
                "system.aaa",
                "application.aaa"
        );

        assertEquals(policies, sortedPolicies);
    }
}
