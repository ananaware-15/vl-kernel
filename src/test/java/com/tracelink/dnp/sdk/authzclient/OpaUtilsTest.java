package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.ContextUtils;
import com.tracelink.dnp.sdk.authzclient.utils.OpaUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;
import org.junit.contrib.java.lang.system.EnvironmentVariables;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

public class OpaUtilsTest {

    private static final String EMPTY = "empty";
    public final EnvironmentVariables environmentVariables = new EnvironmentVariables();
    String ns = "local";
    boolean wvEnabled = true;
    Map<String, String> env = Map.of(
            "NAMESPACE", ns,
            "WV_ENABLE", String.valueOf(wvEnabled)
    );
    @Test
    public void testGenerateFullAuthorizationInfo() {
        String randomAuthzToken = "{\"User\":\"Authz\"}";
        String randomEventTopic = RandomStringUtils.randomAlphabetic(10);
        String randomAppName = RandomStringUtils.randomAlphabetic(10);
        String randomDataspace = RandomStringUtils.randomAlphabetic(10);
        String randomEnvironment = RandomStringUtils.randomAlphabetic(10);
        String randomCluster = RandomStringUtils.randomAlphabetic(10);


        env.forEach(environmentVariables::set);
        Context testingContext = new Context() {
            @Override
            public EventHeaders eventHeaders() {
                return new EventHeaders() {
                    @Override
                    public String eventTopic() {
                        return randomEventTopic;
                    }

                    @Override
                    public String licensePlate() {
                        return null;
                    }

                    @Override
                    public String localizationCode() {
                        return null;
                    }

                    @Override
                    public String publisher() {
                        return null;
                    }

                    @Override
                    public String ownerId() {
                        return null;
                    }

                    @Override
                    public String appName() {
                        return randomAppName;
                    }

                    @Override
                    public String dataspace() {
                        return randomDataspace;
                    }
                };
            }

            @Override
            public Map<String, Object> configuration() {
                return Map.of("environment", randomEnvironment,
                        "cluster", randomCluster);
            }

            @Override
            public Clients client() {
                return null;
            }

            @Override
            public ContextLogger log() {
                return null;
            }

            @Override
            public ContextUtils utils() {
                return null;
            }
        };

        String fullAuthzInfo = OpaUtils.generateFullAuthorizationInfo(testingContext,
                randomAuthzToken, "testEnv:testApp:tesApp:TestMethod:v1");
        assertTrue(JsonObject.fromJson(fullAuthzInfo).get() instanceof JsonObject);
        assertNotNull(JsonObject.fromJson(fullAuthzInfo).get());
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get().getJsonObject("action").getString("currentMethod"),
                randomEventTopic);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                        .getJsonObject("environment").getString("applicationName"), randomAppName);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("environment").getString("dataspace"), randomDataspace);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("environment").getString("cluster"), randomCluster);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("environment").getString("environment"),EnvironmentUtils.getNamespace() );
        assertEquals(randomAuthzToken, JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("principal").toString());
    }

    @Test
    public void testGenerateFullAuthorizationInfoWithEmptyEnvCluster() {
        String randomAuthzToken = "{\"User\":\"Authz\"}";
        String randomEventTopic = RandomStringUtils.randomAlphabetic(10);
        String randomAppName = RandomStringUtils.randomAlphabetic(10);
        String randomDataspace = RandomStringUtils.randomAlphabetic(10);
        Context testingContext = new Context() {
            @Override
            public EventHeaders eventHeaders() {
                return new EventHeaders() {
                    @Override
                    public String eventTopic() {
                        return randomEventTopic;
                    }

                    @Override
                    public String licensePlate() {
                        return null;
                    }

                    @Override
                    public String localizationCode() {
                        return null;
                    }

                    @Override
                    public String publisher() {
                        return null;
                    }

                    @Override
                    public String ownerId() {
                        return null;
                    }

                    @Override
                    public String appName() {
                        return randomAppName;
                    }

                    @Override
                    public String dataspace() {
                        return randomDataspace;
                    }
                };
            }

            @Override
            public Map<String, Object> configuration() {
                return Map.of();
            }

            @Override
            public Clients client() {
                return null;
            }

            @Override
            public ContextLogger log() {
                return null;
            }

            @Override
            public ContextUtils utils() {
                return null;
            }
        };

        String fullAuthzInfo = OpaUtils.generateFullAuthorizationInfo(testingContext,
                randomAuthzToken, "testEnv:testApp:tesApp:TestMethod:v1");
        assertNotNull(JsonObject.fromJson(fullAuthzInfo).get());
        assertNotNull(JsonObject.fromJson(fullAuthzInfo).get());
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get().getJsonObject("action").getString("currentMethod"),
                randomEventTopic);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("environment").getString("applicationName"), randomAppName);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("environment").getString("dataspace"), randomDataspace);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("environment").getString("cluster"), EMPTY);
        assertEquals(JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("environment").getString("environment"), EnvironmentUtils.getNamespace());
        assertEquals(randomAuthzToken, JsonObject.fromJson(fullAuthzInfo).get()
                .getJsonObject("principal").toString());
    }
}
