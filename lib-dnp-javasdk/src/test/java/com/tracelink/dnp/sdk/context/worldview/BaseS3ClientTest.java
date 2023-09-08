package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.runner.RunWith;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

/**
 * Tests for the BaseS3Client
 */
@PrepareForTest({DefaultMetricRegistry.class})
@RunWith(PowerMockRunner.class)
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class BaseS3ClientTest extends S3ClientRxImplTest{

    static S3ClientRxImpl s3ClientRxUnderTest;

    @BeforeClass
    public static void createS3ClientRxImpl() throws Exception {
        s3ClientRxUnderTest = S3ClientRxImplTest.getS3ClientRxImpl();
    }
}

