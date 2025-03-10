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

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger, Mockito.times(2)).warn(logMsg.capture(), logArg.capture());
        var logs = logMsg.getAllValues();
        assertThat(logs.get(0),
                is("Invalid class loader [{}], trying IO thread classloader"));
        assertThat(logs.get(1),
                is("Invalid class loader [{}], creating direct"));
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
