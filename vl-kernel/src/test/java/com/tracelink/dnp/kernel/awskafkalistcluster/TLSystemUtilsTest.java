package com.tracelink.dnp.kernel.awskafkalistcluster;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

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
