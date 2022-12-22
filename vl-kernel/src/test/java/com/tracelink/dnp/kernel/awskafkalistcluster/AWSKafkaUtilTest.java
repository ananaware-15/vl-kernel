package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import org.junit.Test;

import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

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
