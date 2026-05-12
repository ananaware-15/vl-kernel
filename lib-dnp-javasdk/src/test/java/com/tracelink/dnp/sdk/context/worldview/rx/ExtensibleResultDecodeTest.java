package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.ExtensibleSearchResultImpl;
import com.tracelink.dnp.utils.parser.Json;
import org.junit.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

/**
 * Unit tests covering extensible result deserialization for JavaScript custom
 * persister responses.
 */
public class ExtensibleResultDecodeTest {

    /**
     * Covers decoding a read result response with document entries returned by
     * a JavaScript custom persister.
     */
    @Test
    public void shouldDecodeExtensibleReadResultDocumentEntries() {
        String json = "{"
                + "\"documents\":[{"
                + "\"id\":\"doc-1\","
                + "\"payload\":\"{\\\"name\\\":\\\"sample\\\"}\","
                + "\"metadata\":{\"source\":\"js\"}"
                + "}],"
                + "\"nextPageToken\":null,"
                + "\"responseMetadata\":{\"operation\":\"getObject\"}"
                + "}";

        ExtensibleReadResultImpl result = Json.decodeValue(json, ExtensibleReadResultImpl.class).get();

        assertThat(result.documents().size(), is(1));
        assertThat(result.documents().get(0), is(instanceOf(com.tracelink.dnp.sdk.context.worldview.result.ExtensibleReadResultEntryImpl.class)));
        assertThat(result.documents().get(0).id(), is("doc-1"));
        assertThat(result.documents().get(0).payload(), is("{\"name\":\"sample\"}"));
        assertThat(result.responseMetadata().get("operation"), is("getObject"));
    }

    /**
     * Covers decoding a search result response with document entries returned
     * by a JavaScript custom persister.
     */
    @Test
    public void shouldDecodeExtensibleSearchResultDocumentEntries() {
        String json = "{"
                + "\"documents\":[{"
                + "\"id\":\"doc-2\","
                + "\"payload\":\"{\\\"name\\\":\\\"search\\\"}\","
                + "\"metadata\":{\"source\":\"js-search\"}"
                + "}],"
                + "\"nextPageToken\":\"token-1\","
                + "\"responseMetadata\":{\"operation\":\"search\"}"
                + "}";

        ExtensibleSearchResultImpl result = Json.decodeValue(json, ExtensibleSearchResultImpl.class).get();

        assertThat(result.documents().size(), is(1));
        assertThat(result.documents().get(0), is(instanceOf(com.tracelink.dnp.sdk.context.worldview.result.ExtensibleReadResultEntryImpl.class)));
        assertThat(result.documents().get(0).id(), is("doc-2"));
        assertThat(result.documents().get(0).payload(), is("{\"name\":\"search\"}"));
        assertThat(result.nextPageToken(), is("token-1"));
        assertThat(result.responseMetadata().get("operation"), is("search"));
    }
}
