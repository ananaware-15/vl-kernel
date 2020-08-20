package com.tracelink.dnp.sdk.context.worldview.common;

import com.amazonaws.auth.AWS4Signer;
import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.DefaultAWSCredentialsProviderChain;
import com.tracelink.dnp.api.context.worldview.tldb.ESIndexEnumType;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import org.apache.http.HttpHost;
import org.apache.http.HttpRequestInterceptor;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;
import org.elasticsearch.client.RestHighLevelClient;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;
import software.amazon.awssdk.regions.Region;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;


public class ElasticSearchMain {

    public static String methodThatCanThrow() {
        throw new RuntimeException("oops");
    }
    static <T> void fromArrayToCollection(T[] a, Collection<T> c) {
        for (T o : a) {
            c.add(o); // Correct
        }
    }

    public static void main(String[] argv) throws Exception {
//        Try<String> x = Try.of(() -> methodThatCanThrow())
//                .onSuccess(item -> System.out.println("Successfully returned item [" + item + "]"));
//        String y = x.orElse("backup value");
//
//        Observable o = Observable.fromCallable(()-> getRandomString(3));
//
//        System.out.println(LocalDateTime.now());
//        o.subscribe(s -> System.out.println(s));
//        System.out.println(LocalDateTime.now());

        String endpoint = "search-jra-6exnyp7qqlhrm7gthkfjfhovjy.us-east-1.es.amazonaws.com";

        Aws4PresignerParams params = Aws4PresignerParams.builder()
                .awsCredentials(DefaultCredentialsProvider.create().resolveCredentials())
                .signingName("es")
                .signingRegion(Region.US_EAST_1)
                .build();

        Aws4Signer signer = Aws4Signer.create();
        AWSRequestSigningInterceptor interceptor = new AWSRequestSigningInterceptor(signer, params);

        RestHighLevelClient restHighLevelClient = new RestHighLevelClient(RestClient.builder(HttpHost.create(endpoint))
                .setHttpClientConfigCallback(hacb -> hacb.addInterceptorLast(interceptor)));

        Map<String, Object> document = new HashMap<>();
        document.put("title", "Walk the Line");
        document.put("director", "James Mangold");
        document.put("year", "2005");
        document.put("time", LocalDateTime.now());

        Map<String, Object> document2 = new HashMap<>();
        document.put("title", "Escape from Alcatraz");
        document.put("director", "Clint Eastwood");
        document.put("year", "1993");
        document.put("time", LocalDateTime.now());

        List<Map<String, Object>> docs = new ArrayList();
        docs.add(document);
        docs.add(document2);

        Map<String,String> schemas = new HashMap<>();
        ElasticSearchClientRxImpl elasticSearchClientRx = new ElasticSearchClientRxImpl(null,null,restHighLevelClient);
        Single<BulkResponse> single = elasticSearchClientRx.index(ESIndexEnumType.MUTABLE, null, null);

        single.doOnSuccess(br -> Arrays.stream(br.getItems()).forEach(r -> System.out.println(r)))
                .doOnError(e -> e.printStackTrace())
                .subscribe();

        restHighLevelClient.close();
    }

    public static String getRandomString(int seconds) {
        try {
            TimeUnit.SECONDS.sleep(seconds);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        System.out.println("getRandomString on " + Thread.currentThread().getName() + " finished " + LocalDateTime.now());
        return UUID.randomUUID().toString();
    }
}
