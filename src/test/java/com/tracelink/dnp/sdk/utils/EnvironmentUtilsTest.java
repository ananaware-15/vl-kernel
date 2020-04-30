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
        String strName = "STRING";
        String strValue = "VALUE";
        String strDef = "XXX";
        String boolName = "BOOLEAN";
        boolean boolValue = true;
        boolean boolDef = false;
        String intName = "INT";
        int intValue = 23;
        int intDef = 1010;
        String longName = "LONG";
        long longValue = 42;
        long longDef = 2020L;

        Map<String, String> env = Map.of(
                "NAMESPACE", ns,
                "WV_ENABLE", String.valueOf(wvEnabled),
                strName, strValue,
                boolName, String.valueOf(boolValue),
                intName, String.valueOf(intValue),
                longName, String.valueOf(longValue)
        );

        env.forEach(environmentVariables::set);

        assertThat(EnvironmentUtils.getNamespace(), is(ns));

        assertThat(EnvironmentUtils.isWvEnabled(), is(true));

        // String: Test name found
        String val = EnvironmentUtils.getValue(strName, strDef);
        assertThat(val, is(strValue));
        // String: Test name not found
        val = EnvironmentUtils.getValue(strName + "X", strDef);
        assertThat(val, is(strDef));

        // Boolean: Test name found
        boolean boolVal = EnvironmentUtils.getValue(boolName, boolDef);
        assertThat(boolVal, is(boolValue));
        // Boolean: Test name not found
        boolVal = EnvironmentUtils.getValue(boolName + "X", boolDef);
        assertThat(boolVal, is(boolDef));

        // Integer: Test name found
        int intVal = EnvironmentUtils.getValue(intName, intDef);
        assertThat(intVal, is(intValue));
        // Integer: Test name not found
        intVal = EnvironmentUtils.getValue(intName + "X", intDef);
        assertThat(intVal, is(intDef));

        // Long: Test name found
        long longVal = EnvironmentUtils.getValue(longName, longDef);
        assertThat(longVal, is(longValue));
        // Long: Test name not found
        longVal = EnvironmentUtils.getValue(longName + "X", longDef);
        assertThat(longVal, is(longDef));
    }
}
