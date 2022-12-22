package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import io.vertx.codegen.annotations.Nullable;
import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.AsyncFile;
import io.vertx.core.file.CopyOptions;
import io.vertx.core.file.FileProps;
import io.vertx.core.file.FileSystem;
import io.vertx.core.file.FileSystemProps;
import io.vertx.core.file.OpenOptions;
import io.vertx.core.file.impl.FilePropsImpl;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.function.Function;

public class LocalFileSystem implements FileSystem {
    @Override
    public FileSystem copy(String from, String to, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> copy(String from, String to) {
        return null;
    }

    @Override
    public FileSystem copy(String from, String to, CopyOptions options, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> copy(String from, String to, CopyOptions options) {
        return null;
    }

    @Override
    public FileSystem copyBlocking(String from, String to) {
        return null;
    }

    @Override
    public FileSystem copyRecursive(String from, String to, boolean recursive, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> copyRecursive(String from, String to, boolean recursive) {
        return null;
    }

    @Override
    public FileSystem copyRecursiveBlocking(String from, String to, boolean recursive) {
        return null;
    }

    @Override
    public FileSystem move(String from, String to, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> move(String from, String to) {
        return null;
    }

    @Override
    public FileSystem move(String from, String to, CopyOptions options, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> move(String from, String to, CopyOptions options) {
        return null;
    }

    @Override
    public FileSystem moveBlocking(String from, String to) {
        return null;
    }

    @Override
    public FileSystem truncate(String path, long len, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> truncate(String path, long len) {
        return null;
    }

    @Override
    public FileSystem truncateBlocking(String path, long len) {
        return null;
    }

    @Override
    public FileSystem chmod(String path, String perms, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> chmod(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem chmodBlocking(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem chmodRecursive(String path, String perms, String dirPerms, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> chmodRecursive(String path, String perms, String dirPerms) {
        return null;
    }

    @Override
    public FileSystem chmodRecursiveBlocking(String path, String perms, String dirPerms) {
        return null;
    }

    @Override
    public FileSystem chown(String path, @Nullable String user, @Nullable String group,
                            Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> chown(String path, @Nullable String user, @Nullable String group) {
        return null;
    }

    @Override
    public FileSystem chownBlocking(String path, @Nullable String user, @Nullable String group) {
        return null;
    }

    @Override
    public FileSystem props(String path, Handler<AsyncResult<FileProps>> handler) {
        handler.handle(props(path));
        return this;
    }

    @Override
    public Future<FileProps> props(String path) {
        return Try.success(path)
                .map((Function<String, Path>) Path::of)
                .mapTry(p -> Files.readAttributes(p, BasicFileAttributes.class))
                .map(FilePropsImpl::new)
                .map(FileProps.class::cast)
                .map((Function<FileProps, Future<FileProps>>) Future::succeededFuture)
                .getOrElseGet(Future::failedFuture);
    }

    @Override
    public FileProps propsBlocking(String path) {
        return props(path).result();
    }

    @Override
    public FileSystem lprops(String path, Handler<AsyncResult<FileProps>> handler) {
        return null;
    }

    @Override
    public Future<FileProps> lprops(String path) {
        return null;
    }

    @Override
    public FileProps lpropsBlocking(String path) {
        return null;
    }

    @Override
    public FileSystem link(String link, String existing, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> link(String link, String existing) {
        return null;
    }

    @Override
    public FileSystem linkBlocking(String link, String existing) {
        return null;
    }

    @Override
    public FileSystem symlink(String link, String existing, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> symlink(String link, String existing) {
        return null;
    }

    @Override
    public FileSystem symlinkBlocking(String link, String existing) {
        return null;
    }

    @Override
    public FileSystem unlink(String link, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> unlink(String link) {
        return null;
    }

    @Override
    public FileSystem unlinkBlocking(String link) {
        return null;
    }

    @Override
    public FileSystem readSymlink(String link, Handler<AsyncResult<String>> handler) {
        return null;
    }

    @Override
    public Future<String> readSymlink(String link) {
        return null;
    }

    @Override
    public String readSymlinkBlocking(String link) {
        return null;
    }

    @Override
    public FileSystem delete(String path, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> delete(String path) {
        return null;
    }

    @Override
    public FileSystem deleteBlocking(String path) {
        return null;
    }

    @Override
    public FileSystem deleteRecursive(String path, boolean recursive, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> deleteRecursive(String path, boolean recursive) {
        return null;
    }

    @Override
    public FileSystem deleteRecursiveBlocking(String path, boolean recursive) {
        return null;
    }

    @Override
    public FileSystem mkdir(String path, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> mkdir(String path) {
        return null;
    }

    @Override
    public FileSystem mkdirBlocking(String path) {
        return null;
    }

    @Override
    public FileSystem mkdir(String path, String perms, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> mkdir(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem mkdirBlocking(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem mkdirs(String path, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> mkdirs(String path) {
        return null;
    }

    @Override
    public FileSystem mkdirsBlocking(String path) {
        return null;
    }

    @Override
    public FileSystem mkdirs(String path, String perms, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> mkdirs(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem mkdirsBlocking(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem readDir(String path, Handler<AsyncResult<List<String>>> handler) {
        return null;
    }

    @Override
    public Future<List<String>> readDir(String path) {
        return null;
    }

    @Override
    public List<String> readDirBlocking(String path) {
        return null;
    }

    @Override
    public FileSystem readDir(String path, String filter, Handler<AsyncResult<List<String>>> handler) {
        return null;
    }

    @Override
    public Future<List<String>> readDir(String path, String filter) {
        return null;
    }

    @Override
    public List<String> readDirBlocking(String path, String filter) {
        return null;
    }

    @Override
    public FileSystem readFile(String path, Handler<AsyncResult<Buffer>> handler) {
        handler.handle(readFile(path));
        return this;
    }

    @Override
    public Future<Buffer> readFile(String path) {
        return Try.of(() -> Files.readAllBytes(Path.of(path)))
                .map((Function<byte[], Buffer>) Buffer::buffer)
                .map((Function<Buffer, Future<Buffer>>) Future::succeededFuture)
                .getOrElseGet(Future::failedFuture);
    }

    @Override
    public Buffer readFileBlocking(String path) {
        return readFile(path).result();
    }

    @Override
    public FileSystem writeFile(String path, Buffer data, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> writeFile(String path, Buffer data) {
        return null;
    }

    @Override
    public FileSystem writeFileBlocking(String path, Buffer data) {
        return null;
    }

    @Override
    public FileSystem open(String path, OpenOptions options, Handler<AsyncResult<AsyncFile>> handler) {
        return null;
    }

    @Override
    public Future<AsyncFile> open(String path, OpenOptions options) {
        return null;
    }

    @Override
    public AsyncFile openBlocking(String path, OpenOptions options) {
        return null;
    }

    @Override
    public FileSystem createFile(String path, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> createFile(String path) {
        return null;
    }

    @Override
    public FileSystem createFileBlocking(String path) {
        return null;
    }

    @Override
    public FileSystem createFile(String path, String perms, Handler<AsyncResult<Void>> handler) {
        return null;
    }

    @Override
    public Future<Void> createFile(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem createFileBlocking(String path, String perms) {
        return null;
    }

    @Override
    public FileSystem exists(String path, Handler<AsyncResult<Boolean>> handler) {
        handler.handle(exists(path));
        return this;
    }

    @Override
    public Future<Boolean> exists(String path) {
        return Try.success(path)
                .map((Function<String, Path>) Path::of)
                .map(Path::toFile)
                .map(File::exists)
                .map((Function<Boolean, Future<Boolean>>) Future::succeededFuture)
                .getOrElseGet(Future::failedFuture);
    }

    @Override
    public boolean existsBlocking(String path) {
        return exists(path).result();
    }

    @Override
    public FileSystem fsProps(String path, Handler<AsyncResult<FileSystemProps>> handler) {
        return null;
    }

    @Override
    public Future<FileSystemProps> fsProps(String path) {
        return null;
    }

    @Override
    public FileSystemProps fsPropsBlocking(String path) {
        return null;
    }

    @Override
    public FileSystem createTempDirectory(String prefix, Handler<AsyncResult<String>> handler) {
        return null;
    }

    @Override
    public Future<String> createTempDirectory(String prefix) {
        return null;
    }

    @Override
    public String createTempDirectoryBlocking(String prefix) {
        return null;
    }

    @Override
    public FileSystem createTempDirectory(String prefix, String perms, Handler<AsyncResult<String>> handler) {
        return null;
    }

    @Override
    public Future<String> createTempDirectory(String prefix, String perms) {
        return null;
    }

    @Override
    public String createTempDirectoryBlocking(String prefix, String perms) {
        return null;
    }

    @Override
    public FileSystem createTempDirectory(String dir, String prefix, String perms,
                                          Handler<AsyncResult<String>> handler) {
        return null;
    }

    @Override
    public Future<String> createTempDirectory(String dir, String prefix, String perms) {
        return null;
    }

    @Override
    public String createTempDirectoryBlocking(String dir, String prefix, String perms) {
        return null;
    }

    @Override
    public FileSystem createTempFile(String prefix, String suffix, Handler<AsyncResult<String>> handler) {
        return null;
    }

    @Override
    public Future<String> createTempFile(String prefix, String suffix) {
        return null;
    }

    @Override
    public String createTempFileBlocking(String prefix, String suffix) {
        return null;
    }

    @Override
    public FileSystem createTempFile(String prefix, String suffix, String perms,
                                     Handler<AsyncResult<String>> handler) {
        return null;
    }

    @Override
    public Future<String> createTempFile(String prefix, String suffix, String perms) {
        return null;
    }

    @Override
    public String createTempFileBlocking(String prefix, String suffix, String perms) {
        return null;
    }

    @Override
    public FileSystem createTempFile(String dir, String prefix, String suffix, String perms,
                                     Handler<AsyncResult<String>> handler) {
        return null;
    }

    @Override
    public Future<String> createTempFile(String dir, String prefix, String suffix, String perms) {
        return null;
    }

    @Override
    public String createTempFileBlocking(String dir, String prefix, String suffix, String perms) {
        return null;
    }
}
