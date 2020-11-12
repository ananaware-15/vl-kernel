package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Vertx;
import org.apache.commons.io.monitor.FileAlterationListener;
import org.apache.commons.io.monitor.FileAlterationObserver;

import java.io.File;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.Optional;

public class FileMonitor {

    @FunctionalInterface
    public interface UpdateNotificationCallback {
        void accept();
    }

    private static final FileMonitor INSTANCE = new FileMonitor();
    private final Map<String, UpdateNotificationCallback> watchedFiles = Maps.newHashMap();
    private FileAlterationObserver fileAlterationObserver;
    private ContextLogger logger;
    private Vertx vertx;
    private long taskId;
    private boolean enabled = false;

    private FileMonitor() {
    }

    public static FileMonitor getInstance() {
        return INSTANCE;
    }

    /**
     * Initialize the FileMonitor.
     *
     * @param vertx         - Vertx instance
     * @param rootDirectory - Root directory to monitor
     * @param logger        - Context logger
     * @return Try.Success on completion; Try.Failure on error
     */
    public Try<Void> initialize(Vertx vertx, String rootDirectory, ContextLogger logger) {
        return Try.run(() -> {
            Path directory = Paths.get(rootDirectory);

            // Initialize watcher
            fileAlterationObserver = new FileAlterationObserver(directory.toFile());
            fileAlterationObserver.initialize();
            fileAlterationObserver.addListener(new FileMonitorListener(watchedFiles, logger));

            // Setup periodic polling
            this.logger = logger;
            this.vertx = vertx;
            this.taskId = vertx.setPeriodic(2000L, (id) -> poll());

            // Poll once to get a baseline
            poll();
        });
    }

    /**
     * Shutdown the FileMonitor.
     *
     * @return Try.Success on completion; Try.Failure on error
     */
    public Try<Void> shutdown() {
        return Try.run(() -> {
            vertx.cancelTimer(taskId);

            if (fileAlterationObserver != null) {
                fileAlterationObserver.destroy();
                fileAlterationObserver = null;
            }
        });
    }

    /**
     * Enable the FileMonitor.
     *
     * @param enabled - True to enable, false to disable
     */
    public void enable(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * Get a notification if the given file is modified.
     *
     * @param filename - Filename to monitor
     * @param callback - Callback to invoke on change
     */
    public void notifyOnUpdate(String filename, UpdateNotificationCallback callback) {
        if (enabled) {
            filename = Path.of(filename).toAbsolutePath().normalize().toString();
            logger.info("Adding file '{}' to watch list", filename);
            watchedFiles.put(filename, callback);
        }
    }

    private void poll() {
        Optional.ofNullable(fileAlterationObserver).ifPresent(FileAlterationObserver::checkAndNotify);
    }

    private static class FileMonitorListener implements FileAlterationListener {

        private final Map<String, UpdateNotificationCallback> watchedFiles;
        private final ContextLogger logger;

        FileMonitorListener(Map<String, UpdateNotificationCallback> watchedFiles, ContextLogger logger) {
            this.watchedFiles = watchedFiles;
            this.logger = logger;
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
            Path path = file.toPath().toAbsolutePath().normalize();
            String name = path.toString();
            if (watchedFiles.containsKey(name)) {
                logger.info("Notified JavaScript file '{}' modified, reloading", name);
                Try.run(() -> watchedFiles.get(name).accept());
            } else {
                logger.info("Ignoring change to unwatched file '{}'", name);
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
