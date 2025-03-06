package com.tracelink.dnp.kernel.configs;

import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.utils.ResourceUtils;
import io.vertx.core.json.JsonObject;
import org.junit.jupiter.api.Test;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;

public class DeployConfigUtilTest {

    @Test
    public void parseConfigTest() {
        String json = ResourceUtils.loadResource("/deployConfigUtilTest.json", getClass());
        JsonObject jsonObject = new JsonObject(json);
        DeploymentConfig deploymentConfig = DeployConfigUtil.parseConfig(jsonObject);
        assertThat(deploymentConfig, is(notNullValue()));
        assertThat(DeployConfigUtil.deploymentConfigCheckNull(deploymentConfig), is(true));
        assertThat(deploymentConfig.getDeploymentName(), is("4bf0c6e5-2104-4db9-b0fc-2a509c1b24fa"));
        assertThat(deploymentConfig.getDeploymentTag(), is("graphqldep"));
        assertThat(deploymentConfig.getAppsConfig().getApps().size(), is(1));
        assertThat(deploymentConfig.getAppsConfig().getApps().get(0).getName(), is("gql"));
        assertThat(deploymentConfig.getAppsConfig().getApps().get(0).getApplicationId(), is("gql"));
        assertThat(deploymentConfig.getAppsConfig().getApps().get(0).getApplicationStartupPriority(), is("high"));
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
