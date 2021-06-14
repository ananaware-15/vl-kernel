package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.policy.js.PolicyClientJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.vertx.core.json.Json;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.RandomUtils;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({BackendRegistries.class})
public class JsWrapperTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/utils/wrapperTest.js";

    private ReferencedObject<GraalContext> contextRef;
    private JsWrapper jsWrapper;

    public JsWrapperTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        ContextPoolHelper.initGraalContextPool(contextLogger);
        contextRef = ContextPoolHelper.borrowContext();
        jsWrapper = new JsWrapper().init(contextRef);
    }

    @After
    public void afterEach() {
        Optional.ofNullable(contextRef).ifPresent(ReferencedObject::release);

        super.afterEach();
    }

    @Test
    public void testWrapPojoForJavaScript() {
        MyPojo myPojo = generateMyPojo(23, "testWrapPojoForJavaScript");

        Value value = jsWrapper.wrapPojoForJavaScript(myPojo);
        assertThat(value, is(notNullValue()));
        assertThat(value.isProxyObject(), is(true));

        ProxyObject proxyObject = value.asProxyObject();
        assertThat(proxyObject.hasMember("index"), is(true));
        Integer index = (Integer) proxyObject.getMember("index");
        assertThat(index, is(myPojo.index));

        assertThat(proxyObject.hasMember("message"), is(true));
        String message = (String) proxyObject.getMember("message");
        assertThat(message, is(myPojo.message));
    }

    @Test
    public void testWrapJsonForJavaScript() {
        MyPojo myPojo = generateMyPojo(42, "testWrapJsonForJavaScript");

        Value value = jsWrapper.wrapJsonForJavaScript(myPojo.toString());
        assertThat(value, is(notNullValue()));
        assertThat(value.isProxyObject(), is(true));

        ProxyObject proxyObject = value.asProxyObject();
        assertThat(proxyObject.hasMember("index"), is(true));
        Integer index = (Integer) proxyObject.getMember("index");
        assertThat(index, is(myPojo.index));

        assertThat(proxyObject.hasMember("message"), is(true));
        String message = (String) proxyObject.getMember("message");
        assertThat(message, is(myPojo.message));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testWrapListForJavaScript() {
        List<MyPojo> myPojos = IntStream.range(1, RandomUtils.nextInt(3, 5))
                .mapToObj(i -> generateMyPojo(i, "testWrapListForJavaScript"))
                .collect(Collectors.toList());

        Value value = jsWrapper.wrapListForJavaScript(myPojos, true);
        assertThat(value, is(notNullValue()));

        List<?> list = value.as(List.class);
        assertThat(list.size(), is(myPojos.size()));
        for (int i = 0; i < list.size(); i++) {
            Map<String, Object> pojoMap = (Map<String, Object>) list.get(i);
            assertThat(pojoMap.get("index"), is(Integer.valueOf(myPojos.get(i).index).longValue()));
            assertThat(pojoMap.get("message"), is(myPojos.get(i).message));

            List<Integer> stuff = ((List<Long>) pojoMap.get("stuff")).stream()
                    .map(Long::intValue)
                    .collect(Collectors.toList());
            assertThat(stuff, is(myPojos.get(i).stuff));
        }
    }

    @Test
    public void testPojoInJavaScript() {
        MyPojo myPojo = generateMyPojo(99, "testPojoInJavaScript");

        PolicyClientJs policyClient = PowerMockito.mock(PolicyClientJs.class);
        PowerMockito.when(policyClient.verify(anyString()))
                .thenAnswer(inv -> dnpContextJs.getJsWrapper().wrapForJavaScript(myPojo));

        DnpContextJs contextSpy = PowerMockito.spy(dnpContextJs);
        PowerMockito.when(contextSpy.policy()).thenReturn(policyClient);

        JsTestEntity jsEntity = createEntity(contextSpy, "testPojoInJavaScript");
        jsEntity.asyncExecute()
                .map(json -> com.tracelink.dnp.utils.parser.Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).get())
                .map(map -> {
                    assertTrue(map.containsKey("index"));
                    assertTrue(map.containsKey("message"));
                    assertTrue(map.containsKey("stuff"));

                    assertThat(map.get("index"), is(myPojo.index));
                    assertThat(map.get("message"), is(myPojo.message));
                    assertThat(map.get("stuff"), is(myPojo.stuff));

                    return map;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testListInJavaScript() {
        List<MyPojo> myPojos = IntStream.range(1, RandomUtils.nextInt(3, 6))
                .mapToObj(i -> generateMyPojo(i, "testListInJavaScript"))
                .collect(Collectors.toList());

        PolicyClientJs policyClient = PowerMockito.mock(PolicyClientJs.class);
        PowerMockito.when(policyClient.verify(anyString()))
                .thenAnswer(inv -> dnpContextJs.getJsWrapper().wrapForJavaScript(myPojos, true));

        DnpContextJs contextSpy = PowerMockito.spy(dnpContextJs);
        PowerMockito.when(contextSpy.policy()).thenReturn(policyClient);

        JsTestEntity jsEntity = createEntity(contextSpy, "testListInJavaScript");
        jsEntity.asyncExecute()
                .map(json -> com.tracelink.dnp.utils.parser.Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).get())
                .map(map -> {
                    assertTrue(map.containsKey("myPojos"));
                    assertTrue(map.containsKey("flatMap"));

                    List<Map<String, Object>> pojoList = (List<Map<String, Object>>) map.get("myPojos");
                    assertThat(pojoList.size(), is(myPojos.size()));
                    for (int i = 0; i < pojoList.size(); i++) {
                        Map<String, Object> pojoMap = pojoList.get(i);
                        assertThat(pojoMap.get("index"), is(myPojos.get(i).index));
                        assertThat(pojoMap.get("message"), is(myPojos.get(i).message));
                        assertThat(pojoMap.get("stuff"), is(myPojos.get(i).stuff));
                    }

                    List<Object> mapList = (List<Object>) map.get("flatMap");
                    assertThat(mapList.size(), is(myPojos.size() * 3));
                    for (int i = 0; i < myPojos.size(); i++) {
                        int idx = i * 3;
                        assertThat(mapList.get(idx), is(myPojos.get(i).index));
                        assertThat(mapList.get(idx + 1), is(myPojos.get(i).message));
                        assertThat(mapList.get(idx + 2), is(myPojos.get(i).stuff));
                    }

                    return map;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    private static MyPojo generateMyPojo(int index, String testName) {
        return new MyPojo()
                .withIndex(index)
                .withMessage("Hi from " + testName)
                .withStuff(generateStuff());
    }

    private static List<Integer> generateStuff() {
        return IntStream.range(0, RandomUtils.nextInt(4, 8)).boxed().collect(Collectors.toList());
    }

    @SuppressWarnings("unused")
    private static class MyPojo {

        private int index;
        private String message;
        private List<Integer> stuff;

        public MyPojo() {
        }

        public int getIndex() {
            return index;
        }

        public void setIndex(int index) {
            this.index = index;
        }

        public MyPojo withIndex(int index) {
            this.index = index;
            return this;
        }

        public String getMessage() {
            return message;
        }

        public void setMessage(String message) {
            this.message = message;
        }

        public MyPojo withMessage(String message) {
            this.message = message;
            return this;
        }

        public List<Integer> getStuff() {
            return stuff;
        }

        public void setStuff(List<Integer> stuff) {
            this.stuff = stuff;
        }

        public MyPojo withStuff(List<Integer> stuff) {
            this.stuff = stuff;
            return this;
        }

        @Override
        public String toString() {
            return Json.encode(this);
        }
    }
}
