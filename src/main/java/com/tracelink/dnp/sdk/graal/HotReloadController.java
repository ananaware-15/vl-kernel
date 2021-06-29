package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;

import java.util.function.Function;

public class HotReloadController {

    private final DnpContextJs context;
    private final JsEntitySet jsEntities;
    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

    /**
     * Construct HotReloadController.
     *
     * @param context      - DNP JS context
     * @param jsEntities   - JS entity collection
     * @param poolSupplier - Graal context pool supplier
     */
    public HotReloadController(DnpContextJs context,
                               JsEntitySet jsEntities,
                               Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        this.context = context;
        this.jsEntities = jsEntities;
        this.poolSupplier = poolSupplier;
    }

    /**
     * Notification that a file on disk has changed.
     *
     * @param name - Name of the file which has changed
     */
    public void onFileChange(String name) {
        var noops = jsEntities.stream()
                .filter(entity -> entity.onFileChange(name))
                .map(entity -> entity.performNOOP(poolSupplier.apply(entity.getName()), context))
                .toArray(Completable[]::new);

        Completable.mergeArray(noops).subscribeOn(Schedulers.io()).subscribe();
    }
}
