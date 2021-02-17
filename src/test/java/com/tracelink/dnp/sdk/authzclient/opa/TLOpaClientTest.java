package com.tracelink.dnp.sdk.authzclient.opa;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class TLOpaClientTest {

    @Test
    public void removeRegoWordFromDocumentDataPath() {
        String pathWithRego = "system.authorization.manager.rego.allow";
        String pathWithoutRego = "system.authorization.manager.allow";

        assertEquals(pathWithoutRego, TLOpaClient.removeRegoWordFromDocumentDataPath(pathWithRego));
        assertEquals(pathWithoutRego, TLOpaClient.removeRegoWordFromDocumentDataPath(pathWithoutRego));
    }
}