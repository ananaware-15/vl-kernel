package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.AWSClient;
import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Events;
import com.tracelink.dnp.api.context.meter.MeterClient;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;

public class DefaultClients implements Clients {

    private Events events;
    private Database database;
    private AWSClient awsClient;
    private AuthzClient authzClient;
    private SecretClientRx secretClientRx;

    private DefaultClients(){}

    @Override
    public Events events() {
        return events;
    }

    @Override
    public AWSClient awsClient() {
        return awsClient;
    }

    @Override
    public Database database() {
        return database;
    }

    @Override
    public AuthzClient authzClient() {
        return authzClient;
    }

    @Override
    public SecretClientRx secretClient() {
        return secretClientRx;
    }

    @Override
    public MeterClient meter() {
        // Quickly expose meter client in deprecated context
        return DefaultMetricRegistry.instance();
    }

    public static DefaultClientsBuilder builder() {
        return new DefaultClientsBuilder();
    }

    public static final class DefaultClientsBuilder {
        private Events events;
        private Database database;
        private AWSClient awsClient;
        private AuthzClient authzClient;
        private SecretClientRx secretClientRx;

        private DefaultClientsBuilder() {
        }

        public DefaultClientsBuilder withEvents(Events events) {
            this.events = events;
            return this;
        }

        public DefaultClientsBuilder withDatabase(Database database) {
            this.database = database;
            return this;
        }

        public DefaultClientsBuilder withAWSClient(AWSClient awsClient) {
            this.awsClient = awsClient;
            return this;
        }

        public DefaultClientsBuilder withAuthzClient(AuthzClient authzClient) {
            this.authzClient = authzClient;
            return this;
        }

        public DefaultClientsBuilder withSecretClientRx(SecretClientRx secretClient) {
            this.secretClientRx = secretClient;
            return this;
        }

        /**
         * Creates a default context from information given by builder methods
         * @return Default context
         */
        public DefaultClients build() {
            DefaultClients defaultClients = new DefaultClients();
            defaultClients.events = this.events;
            defaultClients.database = this.database;
            defaultClients.awsClient = this.awsClient;
            defaultClients.authzClient = this.authzClient;
            defaultClients.secretClientRx = this.secretClientRx;
            return defaultClients;
        }
    }
}