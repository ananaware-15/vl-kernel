package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadProvider;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Optional;

public class HotReloadProviderImpl implements HotReloadProvider {

    @Override
    public Optional<HotReloadController> getController(DnpContextRx context, String moduleName) {
        return Try.ofNullable(context)
                .map(DnpContextRxImpl.class::cast)
                .map(DnpContextRxImpl::getModuleContext)
                .map(mc -> HotReloadRegistry.getController(moduleName, mc.getManifestId(), mc.getAppversionId()))
                .getOrElseGet(ex -> {
                    context.log().error("Failed to get controller for [" + moduleName + "]", ex);
                    return Optional.empty();
                });
    }
}
