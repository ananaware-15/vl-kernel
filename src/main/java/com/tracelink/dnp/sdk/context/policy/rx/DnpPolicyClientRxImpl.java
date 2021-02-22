package com.tracelink.dnp.sdk.context.policy.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.authzclient.opa.EventInfo;
import com.tracelink.dnp.sdk.authzclient.policy.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

import java.util.Map;

public class DnpPolicyClientRxImpl implements PolicyClientRx {

    private final DnpOpaInput dnpOpaInput;
    private final PolicyVerifier policyVerifier;

    /**
     * @param builder     context builder
     * @param tokenClient auth token client
     */
    public DnpPolicyClientRxImpl(DnpContextBuilder builder, TLAuthzTokenClient tokenClient) {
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
    public Single<Boolean> verify(String policyName) {
        return this.policyVerifier.verify(this.dnpOpaInput, policyName);
    }

    @Override
    public Single<Boolean> verify(String policyName, JsonObject jsonObject) {
        DnpOpaInput dnpOpaInputWithData = DnpOpaInput.generate(this.dnpOpaInput, jsonObject);
        return this.policyVerifier.verify(dnpOpaInputWithData, policyName);
    }
}
