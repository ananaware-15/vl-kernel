package com.tracelink.dnp.sdk.utils;

import org.junit.Rule;
import org.junit.Test;
import org.junit.contrib.java.lang.system.EnvironmentVariables;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({})
public class EnvironmentUtilsTest {

    @Rule
    public final EnvironmentVariables environmentVariables = new EnvironmentVariables();

    @SuppressWarnings("ConstantConditions")
    @Test
    public void runTests() {
        // Need to do all tests at once
        // Once environmentVariables.set() is configured it cannot be changed
        String ns = "test";
        boolean wvEnabled = true;

        Map<String, String> env = Map.of(
                "NAMESPACE", ns,
                "WV_ENABLE", String.valueOf(wvEnabled)
        );

        env.forEach(environmentVariables::set);

        assertThat(EnvironmentUtils.getNamespace(), is(ns));

        assertThat(EnvironmentUtils.isWvEnabled(), is(true));
    }
}
