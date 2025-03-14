package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

public class AWSKafkaUtilTest {

    @Test
    public void testRefreshBootstrapServerAddresses() {
        AWSKafkaUtil util = new AWSKafkaUtil(UnitTestUtils.createUnitTestLogger(getClass()));
        util.refreshBootstrapServerAddresses()
                .doOnSuccess(addr -> assertThat(addr, is(not(blankOrNullString()))))
                .test()
                .assertNoErrors();
    }
}
