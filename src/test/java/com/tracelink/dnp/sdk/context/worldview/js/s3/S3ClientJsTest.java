package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.RequestCharged;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class S3ClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/worldview/s3/s3ClientTest.js";

    private final String eventKey = "folder/file.txt";
    private S3ClientRx s3Client;
    private JsTestEntity jsEntity;
    private MyTestData myTestData;

    public S3ClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        s3Client = PowerMockito.mock(S3ClientRx.class);

        WorldviewClientRx worldviewClientRx = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldviewClientRx.s3()).thenReturn(s3Client);

        DnpContextRx contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldviewClientRx);

        jsEntity = createEntity(new DnpContextJs(contextSpy));

        myTestData = new MyTestData(RandomUtils.nextInt(), uuid(), RandomStringUtils.randomAlphabetic(10));
    }

    @Test
    public void doesObjectExistTest() {
        PowerMockito.when(s3Client.doesObjectExist(any(), anyString())).thenReturn(Single.just(true));

        String event = createEvent("doesObjectExist", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertThat(result.get("result"), is(true));
                })
                .test()
                .assertNoErrors();

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(1)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("doesObjectExist: true"));
    }

    @Test
    public void getObjectTest() {
        GetObjectResponse getObjectResponse = createGetObjectResponse();

        ResponseBytes<GetObjectResponse> responseBytes =
                ResponseBytes.fromByteArray(getObjectResponse, myTestData.toString().getBytes(Charset.defaultCharset()));

        PowerMockito.when(s3Client.getObject(any(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Maybe.just(responseBytes) : Maybe.empty();
        });

        String event = createEvent("getObject", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good.metadata.contentEncoding"), is(getObjectResponse.contentEncoding()));
                    assertThat(result.get("good.metadata.contentLength"), is(getObjectResponse.contentLength().intValue()));
                    assertThat(result.get("good.metadata.eTag"), is(getObjectResponse.eTag()));
                    assertThat(result.get("good.content.name"), is(myTestData.name));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void getStringTest() {
        final String getStringResponse = "Hello from Mock S3!";
        PowerMockito.when(s3Client.getString(any(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Maybe.just(getStringResponse) : Maybe.empty();
        });

        String event = createEvent("getString", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good"), is(getStringResponse));
                    assertThat(result.get("bad"), is(""));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void putObjectTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putString(any(), anyString(), anyString())).thenReturn(Single.just(putObjectResponse));

        String event = createEvent("putObject", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void putStringTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.putString(any(), anyString(), anyString())).thenReturn(Single.just(putObjectResponse));

        String event = createEvent("putString", myTestData.toString());
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void updateObjectTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.updateString(any(), anyString(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Single.just(putObjectResponse)
                    : Single.error(new NotFoundException("Not found"));
        });

        String event = createEvent("updateObject", myTestData);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getName()));
                    assertThat(result.get("bad").toString(), containsString("message: \"Not found\""));
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void updateStringTest() {
        PutObjectResponse putObjectResponse = createPutObjectResponse();
        PowerMockito.when(s3Client.updateString(any(), anyString(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey)
                    ? Single.just(putObjectResponse)
                    : Single.error(new NotFoundException("Not found"));
        });

        String event = createEvent("updateString", myTestData.toString());
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getName()));
                    assertThat(result.get("bad").toString(), containsString("message: \"Not found\""));
                    assertThat(result.get("eTag"), is(putObjectResponse.eTag()));
                    assertThat(result.get("expiration"), is(putObjectResponse.expiration()));
                    assertThat(result.get("versionId"), is(putObjectResponse.versionId()));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void deleteObjectTest() {
        PowerMockito.when(s3Client.delObject(any(), anyString())).thenAnswer(inv -> {
            String key = inv.getArgument(1);
            return key.equals(eventKey) ? Single.just(true) : Single.error(new NotFoundException("Not found"));
        });

        String event = createEvent("deleteObject", myTestData.toString());
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("good"), is(true));
                    assertThat(result.get("bad").toString(), containsString(NotFoundException.class.getName()));
                    assertThat(result.get("bad").toString(), containsString("message: \"Not found\""));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void getPresignedTest() {
        String presignedUrl = "http://foo.bar/moo.txt";
        byte[] bytes = myTestData.toString().getBytes(StandardCharsets.UTF_8);

        PowerMockito.when(s3Client.getPresignedUrl(any(), anyString(), anyInt())).thenReturn(Single.just(presignedUrl));
        PowerMockito.when(s3Client.getPresignedObjectBytes(anyString())).thenAnswer(inv -> {
            String url = inv.getArgument(0);
            return url.equals(presignedUrl) ? Single.just(bytes) : Single.error(new NotFoundException("Not Found"));
        });

        String event = createEvent("presigned", bytes);
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    var result = respToMap(resp);
                    assertThat(result.get("url"), is(presignedUrl));
                    assertThat(result.get("name"), is(myTestData.name));
                    var obj = respToMap(result.get("obj").toString());
                    assertThat(obj.get("name"), is(myTestData.name));
                    assertThat(obj.get("index"), is(myTestData.index));
                    assertThat(obj.get("value"), is(myTestData.value));
                })
                .test()
                .assertNoErrors();
    }

    private String createEvent(String type, Object data) {
        Map<String, Object> event = Map.of(
                "type", type,
                "s3Type", "EPHEMERAL",
                "key", eventKey,
                "data", data
        );

        return Json.encode(event).orElse("");
    }

    private GetObjectResponse createGetObjectResponse() {
        return GetObjectResponse.builder()
                .deleteMarker(false)
                .contentEncoding("application/json")
                .contentLanguage("en-us")
                .contentLength(45L)
                .eTag("my-tag")
                .expiration(Instant.now().toString())
                .requestCharged(RequestCharged.REQUESTER)
                .versionId(uuid())
                .build();
    }

    private PutObjectResponse createPutObjectResponse() {
        return PutObjectResponse.builder()
                .eTag("my-tag")
                .expiration(Instant.now().toString())
                .requestCharged(RequestCharged.REQUESTER)
                .versionId(uuid())
                .build();
    }

    private Map<String, Object> respToMap(String resp) {
        return Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
    }

    @SuppressWarnings("unused")
    private static class MyTestData {
        private int index;
        private String name;
        private String value;

        public MyTestData() {
        }

        public MyTestData(int index, String name, String value) {
            this.index = index;
            this.name = name;
            this.value = value;
        }

        public int getIndex() {
            return index;
        }

        public void setIndex(int index) {
            this.index = index;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }

        @Override
        public String toString() {
            return Json.encode(this).orElse("");
        }
    }
}
