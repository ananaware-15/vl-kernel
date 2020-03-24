package com.tracelink.dnp.sdk.authzclient;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.utils.PolicyUtils;
import io.vertx.reactivex.core.Vertx;
import junit.framework.TestCase;
import org.junit.Test;

import java.util.List;

public class PolicyUtilsTest extends TestCase {

    @Test
    public void testSortAvailablePolicies() {
        List<String> policies = Lists.newArrayList(
                "system.aaa",
                "application.aaa"
        );

        PolicyUtils policyUtils = new PolicyUtils(new TLOpaClient(8181, Vertx.vertx()));
        policies = policyUtils.sortAvailablePolicies(policies);

        List<String> sortedPolicies = Lists.newArrayList(
                "system.aaa",
                "application.aaa"
        );

        assertEquals(policies, sortedPolicies);
    }
}
