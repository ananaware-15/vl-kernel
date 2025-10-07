package com.tracelink.dnp.sdk.context.worldview.js.tls3;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import java.util.*;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;

public class TLS3ClientJsTest extends JsTestBase {
    private static final String ID = "id";
    private static final String ETAG = "etag";
    private static final String VERSION_ID = "versionId";
    private static final String S3_TYPE = "s3Type";
    private static final String ES_TYPE = "esType";
    private static final String KEY = "key";
    private static final String scriptLocation = "src/test/resources/js/context/worldview/tls3/tls3ClientTest.js";
    public static final String S_3_OPTIONS = "s3Options";
    public static final String DATA = "data";
    private static final String FILE_NAME = "fileName";
    private static final String FILE_EXTENSION = "fileExtension";
    private static final String MIME_TYPE = "mimeType";
    private static final String S3_FILE_REFERENCE = "s3FileReference";
    private static final String VERSION = "version";
    private static final String UPLOADED_DATE_TIME = "uploadedDateTime";
    private static final String UPLOADED_BY_USER = "uploadedByUser";

    private TLS3ClientRx tls3ClientRx;
    private JsTestEntity jsEntity;

    public TLS3ClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        tls3ClientRx = PowerMockito.mock(TLS3ClientRx.class);
        WorldviewClientRx worldviewClientRx = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldviewClientRx.tls3()).thenReturn(tls3ClientRx);
        DnpContextRx contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldviewClientRx);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
    }

    @Test
    public void testUpsert() {
        mockUpsert();
        String event = createEvent("upsert", Pair.of(S3_TYPE, "EPHEMERAL"),
                Pair.of(KEY, "folder/file.txt"),
                Pair.of(DATA, new LinkedHashMap<>()),
                Pair.of(ES_TYPE, "MUTABLE"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertResult(result);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

    }

    @Test
    public void testUpsertError() {
        mockUpsert();
        String event = createEvent("upsert",
                Pair.of(S3_TYPE, "EPHEMERAL"),
                Pair.of(KEY, "folder/file.txt"),
                Pair.of(DATA, new LinkedHashMap<>()),
                Pair.of(ES_TYPE, "RANDOM"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertResult(result);
                })
                .doOnError(err -> {
                    assertThat(err.getCause(), is("Invalid ESIndexType 'RANDOM', expecting one of [WRITE_ONCE, MUTABLE]"));
                })
                .test()
                .awaitCount(1);
    }

    @Test
    public void testUpsertWithS3Options() {
        mockUpsert();
        String event = createEvent("upsertWithS3Options",
                Pair.of(S3_TYPE, "EPHEMERAL"),
                Pair.of(KEY, "folder/file.txt"),
                Pair.of(DATA, new LinkedHashMap<>()),
                Pair.of(ES_TYPE, "MUTABLE"),
                Pair.of(S_3_OPTIONS, new TLJsonObject()));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertResult(result);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testUpsertWithS3OptionsError() {
        mockUpsert();
        String event = createEvent("upsertWithS3Options",
                Pair.of(S3_TYPE, "EPHEMERAL"),
                Pair.of(KEY, "folder/file.txt"),
                Pair.of(DATA, new LinkedHashMap<>()),
                Pair.of(ES_TYPE, "MUTABLE"),
                Pair.of(S_3_OPTIONS, new TLJsonObject()));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertResult(result);
                })
                .doOnError(err -> {
                    assertThat(err.getCause(), is("Invalid ESIndexType 'RANDOM', expecting one of [WRITE_ONCE, MUTABLE]"));
                })
                .test()
                .awaitCount(1);
    }

    @Test
    public void testUpsertWithMissingFields() {
        String event = createEvent("upsert"); // No additional fields
        jsEntity.asyncExecute(event)
                .test()
                .awaitCount(1)
                .assertError(Throwable.class)
                .assertErrorMessage("Invalid S3Type 'null', expecting one of [EPHEMERAL, DYNAMIC, STATIC, COMMON, ARCHIVE, TRANSFER, QUARANTINE]");
    }

    private String createEvent(String type, Pair<String, Object>... elements) {
        List<Pair<String, Object>> coreList = Lists.newArrayList(
                Pair.of("type", type));
        if (ArrayUtils.isNotEmpty(elements)) {
            coreList.addAll(Lists.newArrayList(elements));
        }
        return createEvent(coreList);
    }

    private void mockCreateVersionedFileAttachmentJson() {
        String result = "{\"fileName\":\"resume\",\"fileExtension\":\"pdf\",\"mimeType\":\"application/pdf\",\"s3FileReference\":\"attachments/objectType=s3qa-test:tlqeWVProfileAutomation/AutoTestAttachment\",\"fileSize\":3,\"fileStatus\":\"UPLOADED\",\"version\":3,\"uploadedDateTime\":31,\"uploadedByUser\":\"user@gmail.com\"}";
        PowerMockito.when(tls3ClientRx.createVersionedFileAttachmentJson(anyString(), anyString(), anyString(), anyString(), anyInt(), anyLong(), anyString())).thenReturn(Single.just(result));
    }

    @Test
    public void testCreateVersionedFileAttachmentJson() {
        mockCreateVersionedFileAttachmentJson();
        String event = createEvent("createVersionedFileAttachmentJson",
                Pair.of(FILE_NAME, "abcFile"),
                Pair.of(FILE_EXTENSION, "txt"),
                Pair.of(MIME_TYPE, "application/json"),
                Pair.of(S3_FILE_REFERENCE, "s3/example/folder"),
                Pair.of(VERSION, 1),
                Pair.of(UPLOADED_DATE_TIME,1748517028),
                Pair.of(UPLOADED_BY_USER, "abc@tracelink.com"));
        jsEntity.asyncExecute(event)
                .doOnSuccess(resp -> {
                    assertThat(resp, is(not(emptyOrNullString())));
                    Map<String, Object> result = respToMap(resp);
                    assertResultString(result);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private String createEvent(List<Pair<String, Object>> elements) {
        Map<String, Object> event = Maps.newHashMap();
        elements.forEach(el -> event.put(el.getLeft(), el.getRight()));
        return Json.encode(event).orElse("");
    }

    private Map<String, Object> respToMap(String resp) {
        return Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
    }

    private void mockUpsert() {
        TLS3WriteResultEntryImpl entry = new TLS3WriteResultEntryImpl(ID, ETAG, VERSION_ID);
        WriteResult result = new TLS3WriteResultImp(Collections.singletonList(entry));
        PowerMockito.when(tls3ClientRx.upsert(any(), any(), any(), any(), any())).thenReturn(Single.just(result));
    }

    private void assertResult(Map<String, Object> result) throws BadRequestException {
        String goodJson = (String) result.get("good");
        Map<String, Object> goodMap = Json.decodeValue(goodJson, TypeReferences.MAP_STRING_OBJECT).orElseThrow(ex -> new BadRequestException(ex.getMessage()));
        List<Map<String, String>> docs = (List<Map<String, String>>) goodMap.get("documents");
        Map<String, String> doc = docs.get(0);
        assertThat(doc.get("id"), is(ID));
        assertThat(doc.get("s3ETag"), is(ETAG));
        assertThat(doc.get("s3VersionId"), is(VERSION_ID));
    }

    private void assertResultString(Map<String, Object> result) throws BadRequestException {
        String goodJson = result.get("good").toString();
        assertNotNull(goodJson);
    }
}