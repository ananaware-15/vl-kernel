package com.tracelink.dnp.sdk.handlers.events.proxy;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.ProxyEvent;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

public class ProxyEventHandlerRx extends DnpEventHandlerRx<GenericTLObject, GenericTLObject> {

    private final ProxyEvent proxyEvent;
    private final String targetEvent;

    /**
     * Construct a new ProxyEventHandlerRx.
     *
     * @param proxyEvent - Proxy event info
     */
    public ProxyEventHandlerRx(ProxyEvent proxyEvent) {
        this.proxyEvent = proxyEvent;
        this.targetEvent = StringUtils.defaultIfEmpty(proxyEvent.getTargetEvent(), proxyEvent.getInput());
    }

    public String getInput() {
        return proxyEvent.getInput();
    }

    public boolean getDisableTranslation() {
        return proxyEvent.isDisableTranslation();
    }

    public boolean getDisableLinking() {
        return proxyEvent.isDisableLinking();
    }

    public String getOutput() {
        return proxyEvent.getOutput();
    }

    public String[] getPolicies() {
        return proxyEvent.getPolicies();
    }

    public String[] getEnforcementPoints() {
        return proxyEvent.getEnforcementPoints();
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {
        return context.transport().events()
                .send(targetEvent, proxyEvent.getTargetApp(), event, GenericTLObject.class);
    }
}
