package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.io.IOUtils;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.Charset;
import java.nio.file.Paths;
import java.util.List;

public class TLLauncher extends Launcher {
    /**
     * Main entrypoint for program
     *
     * @param args - CLI args
     */
    public static void main(String[] args) {
        System.setProperty("vertx.logger-delegate-factory-class-name", "io.vertx.core.logging.SLF4JLogDelegateFactory");
        var argsList = Lists.newArrayList(args);
        argsList.add("-cluster");
        new TLLauncher().dispatch(argsList.toArray(new String[argsList.size()]));
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        final boolean isLocal = new PropertiesUtils().isLocal();
        final String clusterIgnitePath = "/usr/src/app/config/ignite.xml";
        final String localIgnitePath = "/ignite.xml";
        URL url;
        super.beforeStartingVertx(options);

        /*
        We need to set the metrics factory explicitly to the one
        from micrometer library (io.vertx.micrometer.impl.VertxMetricsFactoryImpl).
        Otherwise if there is for example an application that has the DropWizard and Micrometer libraries available
        Vertex loads factories from both libraries and picks the first one. Which happens to be the DropWizard one.
        Causing the io.vertx.micrometer.backends.BackendRegistries not loading the default registry.
        */
        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                        .setEnabled(true);
        micrometerMetricsOptions.setFactory(new VertxMetricsFactoryImpl());

        InputStream content;
        try {
            if (isLocal) {
                url = TLLauncher.this.getClass().getResource(localIgnitePath);
                content = TLLauncher.this.getClass().getResourceAsStream(localIgnitePath);
                startZooKeeper();
            } else {
                url = Try.of(() -> Paths.get(clusterIgnitePath).toUri().toURL())
                        .getOrElseGet(ign -> null);
                content = new FileInputStream(clusterIgnitePath);
            }

            System.out.printf("Ignite FIle URL: %s \n\t Ignite File Content: %s", url,
                    IOUtils.toString(content, "UTF-8"));
            options.setMetricsOptions(micrometerMetricsOptions)
                    .setClusterManager(new IgniteClusterManager(url))
                    .setHAEnabled(false)
                    .setQuorumSize(20);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    //The zookeeper default config file is located at /usr/local/etc/zookeeper/zoo.cfg
    private static void startZooKeeper() {
        boolean isZkInstalled = execute("zkServer -version")
                .map(result -> result.contains("zkServer.sh"))
                .orElse(false);

        if (!isZkInstalled) {
            System.out.println("Zookeeper Server not installed.");
            System.out.println("Installing Zookeeper Server ...");
            execute("brew install zookeeper")
                    .onFailure(() -> System.out.println("Zookeeper Server failed to be installed"))
                    .onSuccess(() -> System.out.println("Zookeeper Server successfully installed"));
        }

        execute("zkServer status")
                .filter(result -> result.contains("Mode"))
                .onSuccess(() -> System.out.println("Zookeeper Server already started"))
                .recoverWith(th -> {
                    System.out.println("Zookeeper Server not started. Starting zookeeper server ...");
                    return execute("zkServer start")
                            .peek(System.out::println)
                            .onFailure(() -> System.out.println("Zookeeper Server failed to start"))
                            .onSuccess(() -> System.out.println("Zookeeper Server successfully started. "
                                    + "\nIn order to stop Zookeeper Server run the command: zkServer stop"));
                });
    }

    private static Try<String> execute(String command) {
        return Try.of(() -> {
            Process process = Runtime.getRuntime().exec(command);
            int exitValue = process.waitFor();
            if (exitValue != 0) {
                throw new Exception("Abnormal process termination");
            }
            List<String> cliOutput = IOUtils.readLines(process.getInputStream(), Charset.defaultCharset());
            List<String> cliErrorOutput = IOUtils.readLines(process.getErrorStream(), Charset.defaultCharset());
            cliOutput.addAll(cliErrorOutput);
            process.destroy();
            return String.join("\n", cliOutput);
        });
    }
}
