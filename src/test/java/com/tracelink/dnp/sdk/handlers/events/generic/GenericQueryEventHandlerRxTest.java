package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({TLDBDelegator.class})
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GenericQueryEventHandlerRxTest {

    @Mock
    private DnpContextRx context;

    @Mock
    private TLDBClientRx tldbClientRx;

    private static final String dataObject = "experience-manager:uiScreen";

    private static final String QUERY = ""
            + "{\n"
            + "    \"maximumResults\": 10,\n"
            + "    \"pagingInfo\": \"\",\n"
            + "    \"keyFormat\": \"PRIMARY_KEY\",\n"
            + "    \"predicates\": [\n"
            + "        {\n"
            + "            \"type\": \"PREDICATE\",\n"
            + "            \"logicalOperator\": \"AND\",\n"
            + "            \"clauses\": [\n"
            + "                {\n"
            + "                    \"type\": \"PREDICATE\",\n"
            + "                    \"logicalOperator\": \"OR\",\n"
            + "                    \"clauses\": [\n"
            + "                        {\n"
            + "                            \"type\": \"TERM\",\n"
            + "                            \"comparisonOperator\": \"EQ\",\n"
            + "                            \"schemaId\": \"experience-manager:uiScreen\",\n"
            + "                            \"attributeName\": \"indexObjectType\",\n"
            + "                            \"constants\": [\n"
            + "                                \"experience-manager:uiScreen\"\n"
            + "                            ]\n"
            + "                        },\n"
            + "                        {\n"
            + "                            \"type\": \"TERM\",\n"
            + "                            \"comparisonOperator\": \"EQ\",\n"
            + "                            \"schemaId\": \"experience-manager:uiScreen\",\n"
            + "                            \"attributeName\": \"index-route\",\n"
            + "                            \"constants\": [\n"
            + "                                \"/user/settings/footer\"\n"
            + "                            ]\n"
            + "                        }\n"
            + "                    ]\n"
            + "                },\n"
            + "                {\n"
            + "                    \"type\": \"TERM\",\n"
            + "                    \"comparisonOperator\": \"EQ\",\n"
            + "                    \"schemaId\": \"experience-manager:uiScreen\",\n"
            + "                    \"attributeName\": \"indexContextualOwnerId\",\n"
            + "                    \"constants\": [\n"
            + "                        \"00000000-0000-0000-0000-000000000000\"\n"
            + "                    ]\n"
            + "                }\n"
            + "            ]\n"
            + "        }\n"
            + "    ]\n"
            + "}";

    @Before
    public void beforeEach() {
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());

        tldbClientRx = PowerMockito.mock(TLDBClientRx.class);

        WorldviewClientRx worldviewClientRx = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldviewClientRx.tldb()).thenReturn(tldbClientRx);

        context = PowerMockito.mock(DnpContextRx.class);
        PowerMockito.when(context.log()).thenReturn(logger);
        PowerMockito.when(context.worldview()).thenReturn(worldviewClientRx);
    }

    @Test
    public void testProcessEventSuccess() throws Throwable {
        String id = uuid();
        mockTldbClientSuccess(id);

        GenericQueryEventHandlerRx handler = new GenericQueryEventHandlerRx(dataObject);
        handler.processEvent(context, genQuery())
                .doOnSuccess(obj -> {
                    assertThat(obj, is(notNullValue()));

                    var documents = obj.get("documents");
                    assertThat(documents, is(notNullValue()));
                    assertThat(documents, is(instanceOf(List.class)));

                    List<GenericTLObject> documentsList = (List<GenericTLObject>) documents;
                    assertThat(documentsList.size(), is(1));
                    assertThat(documentsList.get(0).get("primaryKey"), is(dataObject + "#" + id));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testProcessEventFailure() throws Throwable {
        Throwable ex = new BadRequestException("Expected");
        mockTldbClientFailure(ex);

        GenericQueryEventHandlerRx handler = new GenericQueryEventHandlerRx(dataObject);
        handler.processEvent(context, genQuery())
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(BadRequestException.class)));
                    assertThat(err.getMessage(),
                            is("Failed query operation on [" + dataObject + "], Error: " + ex.getMessage()));
                })
                .test()
                .assertError(BadRequestException.class);
    }

    @Test
    public void testProcessEventSchemaFailure() throws Throwable {
        String id = uuid();
        mockTldbClientSuccess(id);

        GenericQueryEventHandlerRx handler = new GenericQueryEventHandlerRx("foo:bar");
        handler.processEvent(context, genQuery())
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(BadRequestException.class)));
                    assertThat(err.getMessage(),
                            is("Failed query operation on [foo:bar], Error: schemaId and the event do not match"));
                })
                .test()
                .assertError(BadRequestException.class);
    }

    private GenericTLObject genQuery() throws Throwable {
        return JsonObject.fromJson(QUERY)
                .map(JsonObject::getMap)
                .map((Function<Map<String, Object>, GenericTLObject>) GenericTLObject::new)
                .orElseThrow(ex -> ex);
    }

    private void mockTldbClientSuccess(String id) {
        String primaryKey = dataObject + "#" + id;

        ReadResultEntry entry = PowerMockito.mock(ReadResultEntry.class);
        PowerMockito.when(entry.primaryKey()).thenReturn(Optional.of(primaryKey));

        ReadResult result = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(result.documents()).thenReturn(Collections.singletonList(entry));

        PowerMockito.when(tldbClientRx.query(any(Query.class), any(ReadContext.class))).thenReturn(Single.just(result));
    }

    private void mockTldbClientFailure(Throwable ex) {
        PowerMockito.when(tldbClientRx.query(any(Query.class), any(ReadContext.class))).thenReturn(Single.error(ex));
    }
}
