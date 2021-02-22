package com.tracelink.dnp.sdk.context.policy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.EventInfo;
import com.tracelink.dnp.sdk.authzclient.policy.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Map;

public class DnpPolicyClientImpl implements PolicyClient {

    private final DnpOpaInput dnpOpaInput;
    private final PolicyVerifier policyVerifier;

    /**
     * @param builder     context builder
     * @param tokenClient auth token client
     */
    public DnpPolicyClientImpl(DnpContextBuilder builder, TLAuthzTokenClient tokenClient) {
        ContextLogger logger = builder.getLogger();
        EventInfo eventInfo = EventInfo.builder().withCurrentEventTopic(builder.getHeader().getEventName())
                .withCallingMethod(builder.getHeader().getFromMethod())
                .withRequestDataspace(builder.getHeader().getDataspace()).build();
        JsonObject tokenJson = tokenClient.getAuthzClaims();
        Map<String, Object> moduleConfig = builder.getModuleContext().getConfigMap();
        this.dnpOpaInput = DnpOpaInput.generate(tokenJson, eventInfo, moduleConfig);
        this.policyVerifier = new PolicyVerifier(builder.getOpaClient(), logger);
    }

    @Override
    public Try<Boolean> verify(String policyName) {
        return Try.of(() -> this.policyVerifier.verify(this.dnpOpaInput, policyName).blockingGet());
    }

    @Override
    public Try<Boolean> verify(String policyName, JsonObject jsonObject) {
        DnpOpaInput dnpOpaInputWithData = DnpOpaInput.generate(this.dnpOpaInput, jsonObject);
        return Try.of(() -> this.policyVerifier.verify(dnpOpaInputWithData, policyName).blockingGet());
    }
}
