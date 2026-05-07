package com.tracelink.dnp.sdk.context.worldview.js;

import com.tracelink.dnp.api.context.worldview.custompersister.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.context.worldview.js.extensible.ExtensibleClientJs;
import io.reactivex.Single;
import org.graalvm.polyglot.Value;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;

/**
 * Unit tests covering JavaScript worldview client extensible client creation
 * and delegation.
 */
public class WorldviewClientJsTest {

    private WorldviewClientRx worldviewClientRx;
    private ExtensibleClientRx extensibleClientRx;
    private PolyglotInterop polyglotInterop;
    private WorldviewClientJs worldviewClientJs;

    /**
     * Sets up the mocked reactive worldview clients used by the JavaScript
     * worldview client wrapper tests.
     */
    @Before
    public void setUp() {
        worldviewClientRx = Mockito.mock(WorldviewClientRx.class);
        extensibleClientRx = Mockito.mock(ExtensibleClientRx.class);
        polyglotInterop = Mockito.mock(PolyglotInterop.class);

        Mockito.when(worldviewClientRx.tldb()).thenReturn(Mockito.mock(TLDBClientRx.class));
        Mockito.when(worldviewClientRx.s3()).thenReturn(Mockito.mock(S3ClientRx.class));
        Mockito.when(worldviewClientRx.memcached()).thenReturn(Mockito.mock(MemcachedClientRx.class));
        Mockito.when(worldviewClientRx.elasticsearch()).thenReturn(Mockito.mock(ElasticsearchClientRx.class));
        Mockito.when(worldviewClientRx.tls3()).thenReturn(Mockito.mock(TLS3ClientRx.class));
        Mockito.when(worldviewClientRx.extensible("LSC_SOM")).thenReturn(extensibleClientRx);
        Mockito.when(worldviewClientRx.extensible("")).thenReturn(extensibleClientRx);

        worldviewClientJs = new WorldviewClientJs(worldviewClientRx, polyglotInterop);
    }

    /**
     * Covers the use case where a requested extensible type should return a new
     * JavaScript extensible client wrapper for that type.
     */
    @Test
    public void shouldReturnExtensibleClientForRequestedType() {
        ExtensibleClientJs extensibleClientJs = worldviewClientJs.extensible("LSC_SOM");

        assertThat(extensibleClientJs, instanceOf(ExtensibleClientJs.class));
        Mockito.verify(worldviewClientRx).extensible("LSC_SOM");
    }

    /**
     * Covers the use case where the returned JavaScript extensible client
     * delegates requests to the typed reactive extensible client.
     */
    @Test
    public void shouldDelegateThroughReturnedExtensibleClient() {
        ReadContext readContext = ReadContext.builder().build();
        ReadResult readResult = Mockito.mock(ReadResult.class);
        Value expected = Value.asValue("get-promise");

        Mockito.when(extensibleClientRx.get("doc-1", readContext)).thenReturn(Single.just(readResult));
        Mockito.when(polyglotInterop.toAsyncObject(any())).thenReturn(expected);

        Value actual = worldviewClientJs.extensible("LSC_SOM").get("doc-1", readContext);

        assertThat(actual, is(expected));
        Mockito.verify(worldviewClientRx).extensible("LSC_SOM");
        Mockito.verify(extensibleClientRx).get("doc-1", readContext);
    }
}
