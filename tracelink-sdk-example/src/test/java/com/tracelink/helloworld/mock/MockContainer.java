package com.tracelink.helloworld.mock;

import com.tracelink.sdk.TLObject;
import com.tracelink.sdk.context.Container;
import com.tracelink.hello.response.HelloResponse;
import io.reactivex.Observable;

public class MockContainer implements Container {
    @Override
    public void sendMessage(String eventName, TLObject data) {

    }

    @Override
    public Observable<TLObject> sendASyncMessage(String eventName, TLObject data) {



        Observable<TLObject> observable = Observable.create( emiiter-> {
            Thread t = new Thread( ()-> {

                try {
                    Thread.sleep( 5000 );
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }

                HelloResponse helloResponse = new HelloResponse();
                helloResponse.setMessage("Project created");
                emiiter.onNext( helloResponse );
                emiiter.onComplete();

            });
            t.start();
        }  );
        return observable;
    }
}
