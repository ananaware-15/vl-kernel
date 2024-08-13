package com.tracelink.dnp.sdk.polyglot.largefileimport;

import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.ApplicationEntity;
import com.tracelink.dnp.sdk.polyglot.DnpGuestContext;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;

import java.util.List;

import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.FILE_SYSTEM;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.LOGGER;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.MAIN_SOURCE_PATH;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.METRIC_REGISTRY;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.MODULE_CONTEXT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.VERTX;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.baseline;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.diff;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.FUNCTION_NAME;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.RUN_COUNT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.WARMUP_COUNT;

public class CoordinatorTester implements LargeFileImportTester {

    @Override
    public String name() {
        return getClass().getSimpleName();
    }

    @Override
    public void run() {
        try (ApplicationCoordinator coordinator = createApplicationCoordinator()) {
            ApplicationEntity<GenericTLObject> entity = createApplicationEntity();

            baseline();
            for (int i = 0; i < WARMUP_COUNT; i++) {
                runTestCoordinatorIteration(coordinator, entity);
            }
            diff();
            baseline();

            for (int i = 0; i < RUN_COUNT; i++) {
                runTestCoordinatorIteration(coordinator, entity);
            }
            diff();
        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }

    private void runTestCoordinatorIteration(ApplicationCoordinator coordinator,
                                             ApplicationEntity<?> entity) {
        DnpGuestContext context = new GuestContext(LOGGER);
        var result = coordinator.executeEntity(entity, context, 30000, FUNCTION_NAME, context)
                .blockingGet();
        assert result != null;
    }

    private ApplicationCoordinator createApplicationCoordinator() {
        return ApplicationCoordinator.builder()
                .withFileSystem(FILE_SYSTEM)
                .withLogger(LOGGER)
                .withMessenger(new VerticleMessenger(VERTX, MODULE_CONTEXT, LOGGER))
                .withMetricRegistry(METRIC_REGISTRY)
                .withModuleContext(MODULE_CONTEXT)
                .withVertx(VERTX)
                .build().get();
    }

    private ApplicationEntity<GenericTLObject> createApplicationEntity() {
        return new ApplicationEntity<>(Language.JavaScript,
                "main",
                MAIN_SOURCE_PATH,
                List.of("handleEvent"),
                GenericTLObject.class);
    }
}
