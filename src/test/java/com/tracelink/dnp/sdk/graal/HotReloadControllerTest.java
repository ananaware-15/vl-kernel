package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.RandomUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class HotReloadControllerTest {

    private static final int ENTITY_COUNT = 3;
    private static final String FILENAME_FORMAT = "my-file-%d.js";

    private final AtomicInteger onChangeCount = new AtomicInteger();
    private final AtomicInteger noopCount = new AtomicInteger();
    private HotReloadController controller;

    @Before
    public void beforeEach() {
        TestUtils.setupThreading();
        onChangeCount.set(0);
        noopCount.set(0);

        JsEntitySet jsEntities = new JsEntitySet();
        IntStream.range(0, ENTITY_COUNT)
                .mapToObj(i -> createEntity(String.format(FILENAME_FORMAT, i)))
                .forEach(jsEntities::add);

        controller = new HotReloadController(
                PowerMockito.mock(DnpContextJs.class),
                jsEntities,
                (str) -> null);
    }

    @Test
    public void testOnFileChange() {
        int filenum = RandomUtils.nextInt(0, ENTITY_COUNT);
        String filename = String.format(FILENAME_FORMAT, filenum);

        controller.onFileChange(filename);
        assertThat(onChangeCount.get(), is(ENTITY_COUNT));
        assertThat(noopCount.get(), is(1));
    }

    private JsEntity createEntity(String name) {
        return new HotReloadControllerJsEntity(name, onChangeCount, noopCount);
    }

    private static class HotReloadControllerJsEntity extends JsEntity {

        private final AtomicInteger onChangeCount;
        private final AtomicInteger noopCount;

        HotReloadControllerJsEntity(String name, AtomicInteger onChangeCount, AtomicInteger noopCount) {
            super(name, Collections.emptyList(), null);
            this.name = name;
            this.onChangeCount = onChangeCount;
            this.noopCount = noopCount;
        }

        @Override
        public boolean onFileChange(String name) {
            onChangeCount.incrementAndGet();
            return name.equals(this.name);
        }

        @Override
        public Completable performNOOP(GenericReferencedObjectPool<GraalContext> contextPool,
                                       DnpContextJs dnpContextJs) {
            noopCount.incrementAndGet();
            return Completable.complete();
        }

        @Override
        void reloadSourceFile() {
            // Do nothing
        }
    }
}
