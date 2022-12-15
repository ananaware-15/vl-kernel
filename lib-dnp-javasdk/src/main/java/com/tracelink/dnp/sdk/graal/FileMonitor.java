package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.FileContentsChangeMessage;
import com.tracelink.dnp.sdk.pubsub.messages.HotReloadConfigMessage;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Vertx;
import org.apache.commons.io.monitor.FileAlterationListener;
import org.apache.commons.io.monitor.FileAlterationObserver;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.io.FileFilter;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;

public class FileMonitor {

    static final long INVALID_TASK_ID = -1;
    private final Vertx vertx;
    private final ContextLogger logger;
    private final String rootDirectory;
    private final FileAlterationObserver fileAlterationObserver;
    private final AtomicBoolean polling = new AtomicBoolean(false);
    private final VerticleMessenger messenger;
    private final String subId;
    private long taskId = INVALID_TASK_ID;

    /**
     * Construct a FileMonitor.
     *
     * @param builder - Builder
     */
    private FileMonitor(Builder builder) throws Exception {
        this.vertx = builder.vertx;
        this.logger = builder.logger;
        this.rootDirectory = builder.rootDirectory;
        this.messenger = builder.messenger;
        this.subId = builder.messenger.subscribe(VerticleTopic.HOT_RELOAD_CONFIG_CHANGE, this::onHotReloadChange);

        // Initialize watcher
        FileMonitorListener fileMonitorListener = new FileMonitorListener(builder.messenger, logger);
        fileAlterationObserver = new FileAlterationObserver(
                Path.of(rootDirectory).toFile(), new MonitorFileFilter(rootDirectory));
        fileAlterationObserver.initialize();
        fileAlterationObserver.addListener(fileMonitorListener);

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
            messenger.unsubscribe(subId);
            enable(false);
            fileAlterationObserver.destroy();
        });
    }

    /**
     * Enable the FileMonitor.
     *
     * @param enabled - True to enable, false to disable
     */
    public void enable(boolean enabled) {
        if (enabled) {
            // Start timer if not running
            if (taskId == INVALID_TASK_ID) {
                taskId = vertx.setPeriodic(5000L, (id) -> poll());
                logger.info("ENABLED file monitoring of {}", rootDirectory);
            }
        } else {
            // Cancel timer if running
            if (taskId != INVALID_TASK_ID) {
                vertx.cancelTimer(taskId);
                taskId = INVALID_TASK_ID;
                logger.info("DISABLED file monitoring of {}", rootDirectory);
            }
        }
    }

    /**
     * Get the polling task ID.  Called by the unit tests.
     *
     * @return Polling task ID
     */
    long getTaskId() {
        return taskId;
    }

    /**
     * Notification that the hot reload config has changed.
     *
     * @param data - New configuration
     * @return Completable
     */
    private Completable onHotReloadChange(JsonObject data) {
        return Maybe.just(data)
                .map(HotReloadConfigMessage::fromData)
                .map(HotReloadConfigMessage::isEnable)
                .doOnSuccess(this::enable)
                .ignoreElement();
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    private void poll() {
        if (polling.compareAndSet(false, true)) {
            logger.trace("FileMonitor polling for changes [{}]", getRootDirectory());
            Completable.defer(() -> Completable.fromAction(fileAlterationObserver::checkAndNotify))
                    .doOnComplete(() -> logger.trace("FileMonitor polling complete [{}]", getRootDirectory()))
                    .doOnError(ex ->
                            logger.error("FileMonitor failed to poll for changes [" + getRootDirectory() + "]", ex))
                    .subscribeOn(Schedulers.io())
                    .subscribe(() -> polling.set(false), ex -> polling.set(false));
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
        private VerticleMessenger messenger;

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

        public Builder withMessenger(VerticleMessenger messenger) {
            this.messenger = messenger;
            return this;
        }

        /**
         * Create a new FileMontior.
         *
         * @return New file monitor
         */
        public Try<FileMonitor> build() {
            return Try.of(() -> {
                if (!(ObjectUtils.allNotNull(vertx, logger, messenger)) || StringUtils.isEmpty(rootDirectory)) {
                    throw new IllegalArgumentException(
                            "Vertx, rootDirectory, messenger, and ContextLogger are all required");
                }

                return new FileMonitor(this);
            });
        }
    }

    private static class MonitorFileFilter implements FileFilter {

        private final Path rootDirectory;

        MonitorFileFilter(String rootDirectory) {
            this.rootDirectory = Path.of(rootDirectory);
        }

        @Override
        public boolean accept(File pathname) {
            String path = Try.ofNullable(pathname)
                    .map(File::getAbsolutePath)
                    .map(Path::of)
                    .map(rootDirectory::relativize)
                    .map(Path::toString)
                    .orElse("");

            return StringUtils.isNotEmpty(path)
                    && (path.equals("node_modules")
                    || path.startsWith("node_modules/@tracelink")
                    || !path.startsWith("node_modules/"));
        }
    }

    private static class FileMonitorListener implements FileAlterationListener {

        private final VerticleMessenger messenger;
        private final ContextLogger logger;

        FileMonitorListener(VerticleMessenger messenger, ContextLogger logger) {
            this.messenger = messenger;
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
            String name = file.toPath().toAbsolutePath().normalize().toString();
            logger.info("FileMonitor: Detected change to file: {}", name);
            messenger.publish(VerticleTopic.FILE_CONTENTS_CHANGE, new FileContentsChangeMessage(name));
        }

        @Override
        public void onFileDelete(File file) {
        }

        @Override
        public void onStop(FileAlterationObserver observer) {
        }
    }
}
