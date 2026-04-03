package com.tracelink.dnp.sdk.context.worldview.utils;

/**
 * Configuration object for creating and initializing a Lakehouse client.
 * <p>
 * This class encapsulates the connection details required to connect to a
 * Lakehouse instance, including authentication credentials and database
 * information.
 */
public class LakehouseClientConfig {

    private final String user;
    private final String password;
    private final String host;
    private final int port;
    private final String database;

    /**
     * Creates a new {@code LakehouseClientConfig} instance.
     *
     * @param user the username used to authenticate with Lakehouse
     * @param password the password used to authenticate with Lakehouse
     * @param host the hostname or IP address of the Lakehouse server
     * @param port the port number used to connect to Lakehouse
     * @param database the database name to connect to
     */
    public LakehouseClientConfig(
            String user,
            String password,
            String host,
            int port,
            String database) {
        this.database = database;
        this.password = password;
        this.user = user;
        this.port = port;
        this.host = host;
    }

    /**
     * Returns the configured database name.
     *
     * @return the database name
     */
    public String getDatabase() {
        return database;
    }

    /**
     * Returns the Lakehouse server host.
     *
     * @return the host name or IP address
     */
    public String getHost() {
        return host;
    }

    /**
     * Returns the password used for authentication.
     *
     * @return the authentication password
     */
    public String getPassword() {
        return password;
    }

    /**
     * Returns the port used to connect to Lakehouse.
     *
     * @return the port number
     */
    public int getPort() {
        return port;
    }

    /**
     * Returns the username used for authentication.
     *
     * @return the authentication username
     */
    public String getUser() {
        return user;
    }
}
