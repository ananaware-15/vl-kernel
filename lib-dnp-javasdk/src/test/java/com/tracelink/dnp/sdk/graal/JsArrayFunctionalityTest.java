package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.lang3.RandomUtils;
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
import static org.hamcrest.Matchers.notNullValue;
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
    public void testMapForEach() {
        List<Integer> arrayData = createArrayData();
        JsTestEntity jsEntity = createEntity("testMapForEach");
        jsEntity.asyncExecute(createData(arrayData))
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

                    Mockito.verify(contextLogger, Mockito.atLeast(list.size())).info(msgCaptor.capture(), idx0Captor.capture(), idx1Captor.capture());
                    List<Object> idx0Values = idx0Captor.getAllValues();
                    List<Object> idx1Values = idx1Captor.getAllValues();
                    // Skip the first log
                    for (int idx = 1; idx < list.size() + 1; idx++) {
                        assertThat(idx0Values.get(idx), is(instanceOf(Long.class)));
                        assertThat(idx1Values.get(idx), is(instanceOf(Long.class)));

                        Long val0 = (Long) idx0Values.get(idx);
                        Long val1 = (Long) idx1Values.get(idx);
                        assertThat(val1, is((val0 + 1) * 2));
                    }
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testShiftUnshift() {
        List<Integer> arrayData = createArrayData();
        JsTestEntity jsEntity = createEntity("testShiftUnshift");
        jsEntity.asyncExecute(createData(arrayData))
                .map(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).get())
                .map(map -> {
                    assertTrue(map.containsKey("data"));
                    assertTrue(map.containsKey("last"));
                    assertTrue(map.containsKey("newLength1"));
                    assertTrue(map.containsKey("first"));
                    assertTrue(map.containsKey("newLength2"));

                    Integer last = (Integer) map.get("last");
                    assertThat(last, is(arrayData.get(arrayData.size() - 1)));

                    Integer first = (Integer) map.get("first");
                    assertThat(first, is(arrayData.get(0)));

                    Object data = map.get("data");
                    assertThat(data, is(instanceOf(ArrayList.class)));

                    //noinspection unchecked
                    return (List<Integer>) data;
                })
                .doOnSuccess(list -> {
                    assertThat(list.size(), is(arrayData.size()));

                    // First element should be 99, last should be 999
                    assertThat(list.get(0), is(99));
                    assertThat(list.get(list.size() - 1), is(999));

                    // Rest should be unchanged
                    for (int i = 1; i < list.size() - 1; i++) {
                        assertThat(list.get(i), is(arrayData.get(i)));
                    }
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testEveryFindSome() {
        List<Integer> arrayData = createArrayData();
        JsTestEntity jsEntity = createEntity("testEveryFindSome");
        jsEntity.asyncExecute(createData(arrayData))
                .map(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).get())
                .map(map -> {
                    assertTrue(map.containsKey("data"));
                    assertTrue(map.containsKey("every"));
                    assertTrue(map.containsKey("some"));
                    assertTrue(map.containsKey("found"));
                    assertTrue(map.containsKey("filter"));

                    Boolean every = (Boolean) map.get("every");
                    assertThat(every, is(false));

                    Boolean some = (Boolean) map.get("some");
                    assertThat(some, is(true));

                    Integer found = (Integer) map.get("found");
                    assertThat(found, is(2));

                    Object filter = map.get("filter");
                    assertThat(filter, is(instanceOf(ArrayList.class)));

                    //noinspection unchecked
                    List<Integer> filterList = (List<Integer>) filter;
                    assertThat(filterList.size(), is(arrayData.size() / 2));
                    filterList.forEach(i -> assertThat(i % 2, is(0)));

                    Object data = map.get("data");
                    assertThat(data, is(instanceOf(ArrayList.class)));

                    //noinspection unchecked
                    return (List<Integer>) data;
                })
                .doOnSuccess(list -> {
                    // Array should be unchanged
                    assertThat(list.size(), is(arrayData.size()));
                    for (int i = 0; i < list.size(); i++) {
                        assertThat(list.get(i), is(arrayData.get(i)));
                    }
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testTLCollection() {
        JsTestEntity jsEntity = createEntity("testTLCollection");
        jsEntity.asyncExecute()
                .map(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).get())
                .doOnSuccess(map -> {
                    Object data = map.get("data");
                    assertThat(data, is(notNullValue()));
                    assertThat(data, is(instanceOf(List.class)));

                    List<String> entries = (List<String>) data;
                    assertThat(entries.size(), is(2));

                    ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
                    Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
                    assertThat(msgCaptor.getAllValues().get(0), is("0: topic=pre-foo-bar:v1 entry=[ app: pre-foo, eventTopic: pre-foo-bar:v1 ]"));
                    assertThat(msgCaptor.getAllValues().get(1), is("1: topic=pre-foo-bar:v0 entry=[ app: pre-foo, eventTopic: pre-foo-bar:v0 ]"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private static List<Integer> createArrayData() {
        int size = RandomUtils.nextInt(5, 9);
        return IntStream.range(1, size).boxed().collect(Collectors.toList());
    }

    private static TestData createData(List<Integer> arrayData) {
        return new TestData(arrayData);
    }

    @SuppressWarnings("unused")
    private static class TestData {
        private final List<Integer> array;

        public TestData(List<Integer> array) {
            this.array = array;
        }

        public List<Integer> getArray() {
            return array;
        }
    }
}
