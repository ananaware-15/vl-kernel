package com.tracelink.dnp.kernel.awskafkalistcluster;

import org.junit.Test;

import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

public class TLSystemUtilsTest {

    @Test
    public void testGetSystemEnvKafkaClusterName() {
        assertThat(TLSystemUtils.getSystemEnvKafkaClusterName(), is(not(blankOrNullString())));
    }

    @Test
    public void testGetSystemEnvRegion() {
        assertThat(TLSystemUtils.getSystemEnvRegion(), is(not(blankOrNullString())));
    }
}
