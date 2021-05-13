package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.lang3.RandomUtils;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({DefaultMetricRegistry.class})
public class JsArrayFunctionalityTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/graal/arrayFunctionalityTest.js";

    public JsArrayFunctionalityTest() {
        super(scriptLocation);
    }

    @Test
    @Ignore("Bug: https://tracelink.jira.com/browse/TLNK-33492")
    public void arrayTestMapForEach() {
        List<Integer> arrayData = createArrayData();
        JsTestEntity jsEntity = createEntity("arrayTestMapForEach");
        jsEntity.asyncExecute(createDataJson(arrayData))
                .map(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).get())
                .map(map -> {
                    assertTrue(map.containsKey("data"));

                    Object data = map.get("data");
                    assertThat(data, is(instanceOf(ArrayList.class)));

                    //noinspection unchecked
                    return (List<Integer>) data;
                })
                .doOnSuccess(list -> {
                    assertThat(list.size(), is(arrayData.size()));

                    // Each element should have gone through a map and be 2x the original
                    for (int idx = 0; idx < list.size(); idx++) {
                        assertThat(list.get(idx), is(arrayData.get(idx) * 2));
                    }
                })
                .doOnSuccess(list -> {
                    // Each element in the list should have been logged
                    ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
                    ArgumentCaptor<Object> idx0Captor = ArgumentCaptor.forClass(Object.class);
                    ArgumentCaptor<Object> idx1Captor = ArgumentCaptor.forClass(Object.class);

                    Mockito.verify(contextLogger, Mockito.times(list.size())).info(msgCaptor.capture(), idx0Captor.capture(), idx1Captor.capture());
                    List<Object> idx0Values = idx0Captor.getAllValues();
                    List<Object> idx1Values = idx1Captor.getAllValues();
                    for (int idx = 0; idx < list.size(); idx++) {
                        assertThat(idx0Values.get(idx), is(instanceOf(Long.class)));
                        assertThat(idx1Values.get(idx), is(instanceOf(Long.class)));

                        Long val0 = (Long) idx0Values.get(idx);
                        Long val1 = (Long) idx1Values.get(idx);
                        assertThat(val1, is(val0 * 2));
                    }
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    private static List<Integer> createArrayData() {
        int size = RandomUtils.nextInt(4, 8);
        return IntStream.range(0, size).boxed().collect(Collectors.toList());
    }

    private static String createDataJson(List<Integer> arrayData) {
        GenericTLObject obj = new GenericTLObject().with("array", arrayData);
        return Json.encode(obj).orElseThrow(RuntimeException::new);
    }
}
