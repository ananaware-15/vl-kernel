package com.tracelink.dnp.sdk.context.worldview.utils;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class LakehouseClientConfigTest {

    @Test
    public void constructorShouldInitializeAllFields() {
        String user = "test-user";
        String password = "test-password";
        String host = "localhost";
        int port = 3306;
        String database = "test_db";

        LakehouseClientConfig config = new LakehouseClientConfig(user, password, host, port, database);

        assertEquals(user, config.getUser());
        assertEquals(password, config.getPassword());
        assertEquals(host, config.getHost());
        assertEquals(port, config.getPort());
        assertEquals(database, config.getDatabase());
    }
}