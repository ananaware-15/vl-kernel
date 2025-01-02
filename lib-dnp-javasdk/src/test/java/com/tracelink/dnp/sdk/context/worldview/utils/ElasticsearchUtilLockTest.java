package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.factory.ElasticsearchClientFactory;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import io.reactivex.Single;
import org.elasticsearch.client.RestHighLevelClient;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({ClientFactory.class, AwsHub.class, AwsClientConfigRegistry.class, ElasticsearchClientFactory.class,
        ElasticsearchUtils.class, RestHighLevelClient.class, SubTypeUtils.class})
public class ElasticsearchUtilLockTest extends ContextTestHelper {

    @Before
    public void before() throws Exception {
        super.beforeEach();
        mockFeatureToggleClient();
    }



    @Test
    public void testLock() throws Exception {
        DnpContextBuilder builder = createBuilder();
        DnpContextRxImpl source = (DnpContextRxImpl) builder.buildRx().blockingGet();
        assertThat(source, is(notNullValue()));
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());

        ExecutorService executor = Executors.newFixedThreadPool(3);

        // Callable task to execute the first mapping request
        Callable<Void> task1 = () -> {
            ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.MUTABLE, "testMapping", null, null, logger);
            return null;
        };

        // Callable task to execute the second mapping request
        Callable<Void> task2 = () -> {
            ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.WRITE_ONCE, "testMapping 2", null, null, logger);
            return null;
        };

        // Callable task to execute the second mapping request
        Callable<Void> task3 = () -> {
            ElasticsearchUtils.makeMappingRequestWithLock(source, ESIndexTypeEnum.MUTABLE, "testMapping 3", null, null, logger);
            return null;
        };

        // Execute both tasks in parallel
        List<Callable<Void>> tasks = Arrays.asList(task1, task2, task3);
        List<Future<Void>> futures = executor.invokeAll(tasks);

        // Wait for both tasks to complete and check results
        for (Future<Void> future : futures) {
            try {
                future.get();  // This will throw an exception if the task failed
            } catch (ExecutionException e) {
                System.out.println("Task failed: " + e.getCause().getMessage());
            }
        }

        executor.shutdown();
    }



    private DnpContextBuilder createBuilder() {
        return fillContextBuilder(DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX));
    }
}
