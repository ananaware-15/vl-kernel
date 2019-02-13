package com.tracelink.tde.sdk.annotations;

import com.google.common.collect.Lists;
import com.tracelink.tde.sdk.functional.Try;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.lang.annotation.Annotation;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static java.lang.String.format;

/***
 * Support processing for annotations.
 */
public class  AnnotationProcessor {

    private ClassLoader classLoader;

    /**
     * Set to a value if we unzipped a jar
     */
    File tempDir = null;

    /**
     * The classloader must be correct for processing in Vert.x
     * for the isolation group.
     * @param classLoader Vert.x class loader
     */
    public AnnotationProcessor(ClassLoader classLoader) {
        this.classLoader = classLoader;
    }

    /***
     * Scan the classpath from a source package name recursively looking for classes that contain the annotation
     * @param packageName - Name of package to scan
     * @param annotationClass - Annotation to scan for
     * @return List of classes with matching annotation
     * @throws IOException error reading file
     */
    public List<Class> findAnnotatedClasses(String packageName, Class<? extends Annotation> annotationClass)
            throws IOException {
        return getClassesRecursive(packageName, c -> c.getAnnotation(annotationClass) != null);
    }

    /**
     * Returns the annotation for the class.
     * @param <T> -
     * @param clazz - Class to search for annotation
     * @param annotationClass - Annotation to search on class
     * @return Annotation found on class
     */
    @SuppressWarnings("unchecked")
    public <T extends Annotation> Try<T> getAnnotation(Class clazz, Class<T> annotationClass) {
        return Try.of(() -> (T) clazz.getAnnotation(annotationClass))
                .filter(Objects::nonNull)
                .orElse(() -> Try.failure(
                        new IllegalArgumentException(
                                format("No annotation [%s] found on class", annotationClass.getSimpleName()))
                        )
                );
    }

    /**
     * Scans all classes accessible from the context class loader which belong to the given package and subpackages.
     *
     * @param startingPackage The base package
     * @param predicate The matching predicate
     * @return The classes matching the predicate
     * @throws IOException error reading file
     */
    private List<Class> getClassesRecursive(String startingPackage, Predicate<? super Class> predicate)
            throws IOException {

        String packageName = startingPackage.replace('.', '/');
        String startPath = determineStartPath(packageName);

        return Arrays.asList(Objects.requireNonNull(new File(startPath).listFiles())).stream()
                .map(resource -> new File(resource.getParent()))
                .map(directory -> findClasses(directory, packageName, predicate))
                .flatMap(Collection::stream)
                .distinct()
                .collect(Collectors.toList());
    }

    /**
     * If this is a in a JAR, it will unzip it into a temp directory
     * @param packageName The starting package name
     * @return The starting path for the classes
     * @throws IOException If there was an error in io processing
     */
    private String determineStartPath(String packageName) throws IOException {

        final URL resource1 = classLoader.getResource(packageName);
        String startPath = resource1.getFile();

        if (startPath.contains("!")) {
            // System.out.println("Expanding jars");
            // This is in a jar file.  Must expand the jar
            if (startPath.startsWith("file:")) {
                startPath = startPath.substring(5);
            }
            startPath = startPath.split("!")[0];
            tempDir = new File(expandJar(startPath).toString());
            startPath = tempDir.getPath() + "/" + packageName;
        }
        return startPath;
    }


    /**
     * Recursive method used to find all classes in a given directory and subdirs.
     *
     * @param fileDir   The base directory
     * @param packageName The package name for classes found inside the base directory
     * @return The classes matching the predicate
     */
    private List<Class> findClasses(File fileDir, String packageName, Predicate<? super Class> predicate) {

        final Optional<ArrayList<Class>> aClass = Optional.ofNullable(fileDir)
                .filter(File::exists)
                .filter(File::isFile)
                .map(File::getName)
                .filter(name -> name.endsWith(".class"))
                .map(x -> toClass(packageName))
                .map(Lists::newArrayList);

        if (aClass.isPresent()) {
            return aClass.get();
        }

        return Stream.of(getFilesIn(fileDir))
                .map(dir -> findClasses(dir, packageName + "." + dir.getName(), predicate))
                .filter(Objects::nonNull)
                .flatMap(Collection::stream)
                .filter(predicate::test)
                .collect(Collectors.toList());
    }

    private File[] getFilesIn(File fileDir) {
        if (fileDir.listFiles() == null) {
            return new File[0];
        }
        return fileDir.listFiles();
    }

    private Class toClass(String packageName) {
        return Try.of(() -> classLoader.loadClass(cleanupPackageName(packageName)))
                .onFailure(Throwable::printStackTrace)
                .orElse((Class) null);
    }

    private String cleanupPackageName(String packageName) {
        if (packageName.startsWith(".")) {
            packageName = packageName.substring(1);
        }
        packageName = packageName.replace("/", ".");
        packageName = packageName.substring(0, packageName.length() - 6);
        return packageName;
    }

    private Path expandJar(String jarPath) throws IOException {
        Path tempDir = Files.createTempDirectory("temp_tde");

        byte[] buffer = new byte[1024];
        ZipInputStream zis = new ZipInputStream(new FileInputStream(jarPath));
        ZipEntry zipEntry = zis.getNextEntry();
        while (zipEntry != null) {
            File newFile = new File(tempDir.toString(), zipEntry.getName());
            if (zipEntry.isDirectory()) {
                newFile.mkdirs();
                zipEntry = zis.getNextEntry();
                continue;
            }
            FileOutputStream fos = new FileOutputStream(newFile);
            int len;
            while ((len = zis.read(buffer)) > 0) {
                fos.write(buffer, 0, len);
            }
            fos.close();
            zipEntry = zis.getNextEntry();
        }
        zis.closeEntry();
        zis.close();
        return tempDir;
    }


}
