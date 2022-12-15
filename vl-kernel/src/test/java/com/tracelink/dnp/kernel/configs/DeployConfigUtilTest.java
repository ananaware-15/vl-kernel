package com.tracelink.dnp.kernel.configs;

import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import io.vertx.core.json.JsonObject;
import org.junit.Test;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.junit.Assert.assertThat;

public class DeployConfigUtilTest {

    @Test
    public void parseConfigTest() {
        String json = "{\n" +
                "  \"appsYaml\" : \"apps:\\n- name: gql\\n  applicationId: gql\\n" +
                "  manifests:\\n  - manifestIdentifier: mid1\\n    modules:\\n      - name: module-graphql\\n      " +
                "  buildName: release-edison-2020.2.0-16\\n        provider: prometheus\\n        jarfile: " +
                "build/output/module-graphql-release-edison-2020.2.0-16.jar\\n        aws: |-\\n          region: " +
                "us-east-1\\n          maxErrorRetry: 10\\n          connectionTimeout: 5000\\n          baseDelay: " +
                "100\\n          throttledBaseDelay: 500\\n          maxBackoff: 20000\\n          " +
                "s3Configuration:\\n            s3Category2BucketMappings:\\n            - bucketList:\\n            " +
                "    - ephemeral\\n              s3Category: EphemeralS3\\n            - bucketList:\\n              " +
                "  - dynamic\\n              s3Category: DynamicS3\\n            - bucketList:\\n                - " +
                "static\\n              s3Category: StaticS3\\n            configuredBuckets:\\n            - bucket:" +
                "  devkubvir-plattest03-dnp-dynamic\\n              bucketName: dynamic\\n              " +
                "clientSideEncryption: true\\n              defaultBucket: true\\n              serverSideEncryption:" +
                " false\\n            - bucket: devkubvir-plattest03-dnp-ephemeral\\n              bucketName: " +
                "ephemeral\\n              clientSideEncryption: false\\n              defaultBucket: false\\n       " +
                "       serverSideEncryption: true\\n            - bucket: devkubvir-plattest03-dnp-archive\\n       " +
                "       bucketName: archive\\n              clientSideEncryption: false\\n              " +
                "defaultBucket: false\\n              archiveBucket: true\\n              serverSideEncryption: " +
                "true\\n            - bucket: devkubvir-plattest03-dnp-static\\n              bucketName: static\\n  " +
                "            clientSideEncryption: false\\n              defaultBucket: false\\n              " +
                "serverSideEncryption: true\\n            failOnClassNotMapped: true\\n        configs:\\n          -" +
                " name: s3bucket\\n            value: dnp-test-platform-artifacts\\n          - name: seedFilePath\\n  " +
                "          value: seeddata/graphqldep-seed.json\\n          - name: initialOutboundDataSpace\\n        " +
                "    value: default\\n          - name: initialOwner\\n            value: prometheus\",\n" +
                "  \"tldbYaml\" : \"highThroughputWV: false\\nrdsBlockCacheMb: 128\\nrdsIndexBlockCacheMb: " +
                "10\\nrdsMainBlockSizeBytes: 524288\\nrdsIndexBlockSizeBytes: " +
                "4096\\nsetPinL0FilterAndIndexBlocksInCache: true\\nlogGcIdleWindow: 15000\\nrdsMaxOpenFile: " +
                "20\\nftsNRTCommitSize: 5000\",\n" +
                "  \"deploymentTag\" : \"graphqldep\",\n" +
                "  \"deploymentName\" : \"4bf0c6e5-2104-4db9-b0fc-2a509c1b24fa\",\n" +
                "  \"jarS3BucketName\" : \"dnp-test-platform-artifacts\",\n" +
                "  \"kernelYaml\": \"\\ncpu:\\n  defaultcpu: 500m\\n  requestcpu: 500m\\n" +
                "memory:\\n  defaultMemory: 4000Mi\\n  requestMemory: 4000Mi\\n" +
                "memoryPercentForMaxHeap: 80\"" +
                "}";

        JsonObject jsonObject = new JsonObject(json);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(jsonObject);
        assertThat(deploymentConfig, is(notNullValue()));
        assertThat(DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig), is(true));
        assertThat(deploymentConfig.getDeploymentName(), is("4bf0c6e5-2104-4db9-b0fc-2a509c1b24fa"));
        assertThat(deploymentConfig.getDeploymentTag(), is("graphqldep"));
        assertThat(deploymentConfig.getAppsConfig().getApps().size(), is(1));
        assertThat(deploymentConfig.getKernelConfig(), is(notNullValue()));
        assertThat(deploymentConfig.getKernelConfig().getCpu(), is(notNullValue()));
        assertThat(deploymentConfig.getKernelConfig().getCpu().getDefaultcpu(), is("500m"));
        assertThat(deploymentConfig.getKernelConfig().getCpu().getRequestcpu(), is("500m"));
        assertThat(deploymentConfig.getKernelConfig().getMemory(), is(notNullValue()));
        assertThat(deploymentConfig.getKernelConfig().getMemory().getDefaultMemory(), is("4000Mi"));
        assertThat(deploymentConfig.getKernelConfig().getMemory().getRequestMemory(), is("4000Mi"));
        assertThat(deploymentConfig.getKernelConfig().getMemoryPercentForMaxHeap(), is(80));
    }
}
