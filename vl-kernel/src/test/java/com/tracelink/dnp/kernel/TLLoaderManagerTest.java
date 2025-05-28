package com.tracelink.dnp.kernel;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.deploy.DeploymentData;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.net.URLClassLoader;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class TLLoaderManagerTest {

    private ContextLogger logger;
    private TLLoaderManager manager;

    @BeforeEach
    public void beforeEach() {
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        manager = new TLLoaderManager();
    }

    @Test
    public void testGetCurrentClassLoader() {
        URLClassLoader actual = TLLoaderManager.getCurrentClassLoader(logger);
        assertThat(actual, is(notNullValue()));
        assertThat(actual.getURLs().length, is(1));
        assertThat(actual.getURLs()[0].toString(), is("file:/usr/src/app/config"));
    }

    @Test
    public void testGetClassLoader() {
        String isoGroup = "testGroup";
        DeploymentData dd = new DeploymentData().withIsoGroup(isoGroup);
        TLLoaderManager.ClassLoaderHolder holder = manager.getClassLoader(dd, logger);
        assertThat(holder, is(notNullValue()));
        assertThat(holder.group, is(isoGroup));
        assertThat(holder.loader, is(notNullValue()));

        var holders = manager.getClassLoaders();
        assertThat(holders.size(), is(1));
        assertThat(holders.containsKey(isoGroup), is(true));
    }

    @Test
    public void testRemoveByDeploymentId() {
        String isoGroup = "testGroup";
        DeploymentData dd = new DeploymentData().withIsoGroup(isoGroup);
        TLLoaderManager.ClassLoaderHolder holder = manager.getClassLoader(dd, logger);
        assertThat(holder, is(notNullValue()));

        var holders = manager.getClassLoaders();
        assertThat(holders.size(), is(1));

        String deploymentId = "testDeploymentId";
        holder.setDeploymentId(deploymentId);

        manager.removeByDeploymentId(deploymentId);
        assertThat(holders.size(), is(0));
    }
}
