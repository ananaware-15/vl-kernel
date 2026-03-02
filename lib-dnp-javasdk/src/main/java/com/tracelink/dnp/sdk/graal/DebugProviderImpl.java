package com.tracelink.dnp.sdk.graal;

import com.google.auto.service.AutoService;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugController;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugProvider;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Optional;

@AutoService(RemoteDebugProvider.class)
public class DebugProviderImpl implements RemoteDebugProvider {

    /**
     * Find a RemoteDebugController.
     *
     * @param context    - DNP context
     * @param moduleName - Module name
     * @return Optional.of(controller) if found; otherwise Optional.emtpy()
     */
    @Override
    public Optional<RemoteDebugController> getController(DnpContextRx context, String moduleName) {
        return Try.ofNullable(context)
                .map(DnpContextRxImpl.class::cast)
                .map(DnpContextRxImpl::getModuleContext)
                .map(mc -> RemoteDebugRegistry.getController(moduleName, mc.getManifestId(), context.log()))
                .getOrElseGet(ex -> {
                    context.log().error("Failed to get controller for [" + moduleName + "]", ex);
                    return Optional.empty();
                });
    }
}
