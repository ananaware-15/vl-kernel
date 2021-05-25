package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Vertx;
import org.apache.commons.io.monitor.FileAlterationListener;
import org.apache.commons.io.monitor.FileAlterationObserver;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class FileMonitor {

    @FunctionalInterface
    public interface UpdateNotificationCallback {
        void accept();
    }

    private final Map<String, UpdateNotificationCallback> watchedFiles = Maps.newHashMap();
    private final Vertx vertx;
    private final ContextLogger logger;
    private final FileMonitorListener fileMonitorListener;
    private final FileAlterationObserver fileAlterationObserver;
    private final long taskId;
    private final AtomicBoolean polling = new AtomicBoolean(false);

    /**
     * Construct a FileMonitor.
     *
     * @param vertx         - Vertx instance
     * @param rootDirectory - Root directory to monitor
     * @param logger        - Context logger
     */
    private FileMonitor(Vertx vertx, String rootDirectory, ContextLogger logger) throws Exception {
        this.vertx = vertx;
        this.logger = logger;
        this.fileMonitorListener = new FileMonitorListener(watchedFiles, logger);

        // Initialize watcher
        fileAlterationObserver = new FileAlterationObserver(Path.of(rootDirectory).toFile());
        fileAlterationObserver.initialize();
        fileAlterationObserver.addListener(fileMonitorListener);

        // Setup periodic polling
        taskId = vertx.setPeriodic(5000L, (id) -> poll());

        // Poll once to get a baseline
        poll();
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Get the directory that is being monitored.
     *
     * @return Root directory
     */
    public String getRootDirectory() {
        return fileAlterationObserver.getDirectory().toString();
    }

    /**
     * Shutdown the FileMonitor.
     */
    public void shutdown() {
        Try.run(() -> {
            fileMonitorListener.enable(false);
            vertx.cancelTimer(taskId);
            fileAlterationObserver.destroy();
        });
    }

    /**
     * Enable the FileMonitor.
     *
     * @param enabled - True to enable, false to disable
     */
    public void enable(boolean enabled) {
        fileMonitorListener.enable(enabled);
    }

    /**
     * Get a notification if the given file is modified.
     *
     * @param filename - Filename to monitor
     * @param callback - Callback to invoke on change
     */
    public void notifyOnUpdate(String filename, UpdateNotificationCallback callback) {
        filename = Path.of(filename).toAbsolutePath().normalize().toString();
        logger.info("Adding file '{}' to watch list", filename);
        watchedFiles.put(filename, callback);
    }

    private void poll() {
        if (polling.compareAndSet(false, true)) {
            logger.debug("FileMonitor polling for changes [{}]", getRootDirectory());
            Completable.defer(() -> Completable.fromAction(fileAlterationObserver::checkAndNotify))
                    .subscribeOn(Schedulers.io())
                    .subscribe(() -> {
                        logger.debug("FileMonitor polling complete [{}]", getRootDirectory());
                        polling.set(false);
                    }, ex -> {
                        logger.error("FileMonitor failed to poll for changes [" + getRootDirectory() + "]", ex);
                        polling.set(false);
                    });
        } else {
            logger.warn("FileMonitor already polling [{}]", getRootDirectory());
        }
    }

    /**
     * Builder used to create file monitors.
     */
    public static class Builder {
        private Vertx vertx;
        private String rootDirectory;
        private ContextLogger logger;

        public Builder withVertx(Vertx vertx) {
            this.vertx = vertx;
            return this;
        }

        public Builder withRootDirectory(String rootDirectory) {
            this.rootDirectory = rootDirectory;
            return this;
        }

        public Builder withLogger(ContextLogger logger) {
            this.logger = logger;
            return this;
        }

        /**
         * Create a new FileMontior.
         *
         * @return New file monitor
         */
        public Try<FileMonitor> build() {
            if (!(ObjectUtils.allNotNull(vertx, logger)) || StringUtils.isEmpty(rootDirectory)) {
                throw new IllegalArgumentException("Vertx, rootDirectory, and ContextLogger are all required");
            }

            return Try.of(() -> new FileMonitor(vertx, rootDirectory, logger));
        }
    }

    private static class FileMonitorListener implements FileAlterationListener {

        private final Map<String, UpdateNotificationCallback> watchedFiles;
        private final ContextLogger logger;
        private boolean enabled;

        FileMonitorListener(Map<String, UpdateNotificationCallback> watchedFiles, ContextLogger logger) {
            this.watchedFiles = watchedFiles;
            this.logger = logger;
        }

        void enable(boolean enabled) {
            this.enabled = enabled;
        }

        @Override
        public void onStart(FileAlterationObserver observer) {
        }

        @Override
        public void onDirectoryCreate(File directory) {
        }

        @Override
        public void onDirectoryChange(File directory) {
        }

        @Override
        public void onDirectoryDelete(File directory) {
        }

        @Override
        public void onFileCreate(File file) {
        }

        @Override
        public void onFileChange(File file) {
            String name = file.toPath().toAbsolutePath().normalize().toString();
            if (enabled && watchedFiles.containsKey(name)) {
                logger.info("Notified JavaScript file '{}' modified, reloading", name);
                Try.run(() -> watchedFiles.get(name).accept());
            } else {
                logger.debug("Ignoring change to unwatched file '{}'", name);
            }
        }

        @Override
        public void onFileDelete(File file) {
        }

        @Override
        public void onStop(FileAlterationObserver observer) {
        }
    }
}
