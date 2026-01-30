package com.tracelink.dnp.sdk.graal;

import com.google.auto.service.AutoService;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadProvider;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Optional;

@AutoService(HotReloadProvider.class)
public class HotReloadProviderImpl implements HotReloadProvider {

    /**
     * Find a HotReloadController.
     *
     * @param context    - DNP context
     * @param moduleName - Module name
     * @return Optional.of(controller) if found; otherwise Optional.emtpy()
     */
    @Override
    public Optional<HotReloadController> getController(DnpContextRx context, String moduleName) {
        return Try.ofNullable(context)
                .map(DnpContextRxImpl.class::cast)
                .map(DnpContextRxImpl::getModuleContext)
                .map(mc -> HotReloadRegistry.getController(moduleName, mc.getManifestId(), context.log()))
                .getOrElseGet(ex -> {
                    context.log().error("Failed to get controller for [" + moduleName + "]", ex);
                    return Optional.empty();
                });
    }
}
