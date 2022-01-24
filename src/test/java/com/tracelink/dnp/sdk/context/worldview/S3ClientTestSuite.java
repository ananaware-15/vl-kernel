package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientFactoryTest;
import com.tracelink.dnp.sdk.context.worldview.factory.S3ClientRxFactoryTest;
import com.tracelink.dnp.sdk.context.worldview.js.s3.S3ClientJsTest;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilderTest;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTestAC;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTestAC_Disabled;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTestAC_LinkingDisabled;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest_Versioning;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;

/**
 * Test suite to run all S3 related tests. Before running it, please comment out
 * the @Ignore annotation when present in any of the classes in the SuiteClasses list below.
 * Also please comment out the lines that contains .range method call in {@link BaseS3Client}
 */
@RunWith(Suite.class)
@Suite.SuiteClasses({S3ClientRxBuilderTest.class, S3ClientRxImplTest.class, S3ClientRxFactoryTest.class,
        S3ClientRxImplTestAC.class, S3ClientRxImplTestAC_LinkingDisabled.class, S3ClientBuilderTest.class,
        S3ClientImplTest.class, S3ClientFactoryTest.class, S3ClientImplTestAC.class, S3ClientJsTest.class,
        S3ClientRxImplTestAC_Disabled.class, S3ClientRxImplTest_Versioning.class})
public class S3ClientTestSuite {
}