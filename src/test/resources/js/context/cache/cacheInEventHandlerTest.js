/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testBasicCacheOperations(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);
    context.instanceCacheClient().createCache();
    console.log("%%%%%%% created cacheClient");

    var cache = context.instanceCacheClient().getCache();
    console.log("size of the cache: " + cache.size())

    // Put a couple items in the cache, one by one
    cache.put("hello-world:v1", "abc");
    cache.put("good-morning:v1", "xyz");

    // Get each item individually
    var firstValue1 = cache.get("hello-world:v1");
    var firstValue2 = cache.get("good-morning:v1");
    var firstValues = {"hello-world:v1": firstValue1, "good-morning:v1": firstValue2};
    console.log("values returned by the cache client: " + firstValues);
    var firstSize = cache.size();

    // Remove one item
    cache.remove("good-morning:v1");

    // Attempt to get items again
    var secondValue1 = cache.get("hello-world:v1");
    var secondValue2 = cache.get("good-morning:v1");
    var secondValues = {"hello-world:v1": secondValue1, "good-morning:v1": secondValue2};
    console.log("values returned by the cache client: " + secondValues);
    var secondSize = cache.size();

    cache.clear();

    return {
        "first": {
            "values": firstValues,
            "size": firstSize
        },
        "second": {
            "values": secondValues,
            "size": secondSize
        }
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testBatchCacheOperations(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);
    context.instanceCacheClient().createCache();
    console.log("%%%%%%% created cacheClient");

    var cache = context.instanceCacheClient().getCache();
    console.log("size of the cache: " + cache.size());

    // Perform batch put
    cache.put({"hello-world:v1": "abc", "good-morning:v1": "xyz", "goodbye:v1": "zyx"})

    // Perform batch get
    var firstValues = cache.get(["hello-world:v1", "good-morning:v1", "goodbye:v1"]);
    console.log("values returned by the cache client: " + firstValues);
    var firstSize = cache.size();

    // Perform batch remove
    cache.remove(["good-morning:v1", "goodbye:v1"]);

    // Perform batch get again
    var secondValues = cache.get(["hello-world:v1", "good-morning:v1", "goodbye:v1"]);
    console.log("values returned by the cache client: " + secondValues);
    var secondSize = cache.size();

    cache.clear();

    return {
        "first": {
            "values": firstValues,
            "size": firstSize
        },
        "second": {
            "values": secondValues,
            "size": secondSize
        }
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheWithLoadFunction(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);
    var duration = 6.00;
    context.instanceCacheClient().createCache((param) => {
        let a = 1;
        sleep(duration);
        return a + " " + param + " Do Some Expensive operation";
    });

    console.log("%%%%%%% created cacheClient");

    var cache = context.instanceCacheClient().getCache();
    console.log("size of the cache: " + cache.size());

    var firstValues = cache.get("hello-world:v1");
    console.log("values returned by the cache client: " + firstValues);
    var firstSize = cache.size();

    // Perform batch remove
    cache.remove("hello-world:v1");

    var secondValues = cache.get("hello-world:v2");
    var secondSize = cache.size();

    cache.clear();

    return {
        "first": {
            "values": firstValues,
            "size": firstSize
        },
        "second": {
            "values": secondValues,
            "size": secondSize
        }
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheWithParameters(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);

    var size = 1.00;
    var duration = 6.00;
    var durationUnit = "SECONDS";

    var cache = context.instanceCacheClient().createCache(size, duration, durationUnit);
    console.log("size of the cache: " + cache.size());

    cache.put("hello", "v1");

    var firstValue = cache.get("hello");
    var firstSize = cache.size();
    sleep(duration);

    var secondValue = cache.get("hello");
    var secondSize = cache.size();

    cache.put("hellov2", "v2");


    cache.put("hellov3", "v3");

    var thirdValue = cache.get("hellov3");
    var thirdSize = cache.size();

    var fourthValue = cache.get("hellov2");
    var fourthSize = cache.size();

    cache.clear();

    return {
        "first": {
            "values": firstValue,
            "size": firstSize
        },
        "second": {
            "values": secondValue,
            "size": secondSize
        },
        "third": {
            "values": thirdValue,
            "size": thirdSize
        },
        "fourth": {
            "values": fourthValue,
            "size": fourthSize
        }
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheWithLoadFunctionAndParameters(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);

    var size = 2.00;
    var duration = 6.00;
    var durationUnit = "SECONDS";
    context.instanceCacheClient().createCache(size, duration, durationUnit, (param) => {
        let a = 1;
        sleep(duration);
        return a + " " + param + " Do Some Expensive operation";
    });

    console.log("%%%%%%% created cacheClient");

    var cache = context.instanceCacheClient().getCache();
    console.log("size of the cache: " + cache.size());

    cache.put("hello", "v1");
    sleep(duration);
    cache.put("hellov2", "v2");
    sleep(duration);

    var firstValue = cache.get("hello-world:v1");
    console.log("values returned by the cache client: " + firstValue);
    var firstSize = cache.size();

    var secondValue = cache.get("hello-world:v2");
    var secondSize = cache.size();

    var thirdValue = cache.get("hello");
    var thirdSize = cache.size();

    var fourthValue = cache.get("hellov2");
    var fourthSize = cache.size();


    cache.put("hellov3", "v3");
    var fifthValue = cache.get("hellov3");
    var fifthSize = cache.size();

    var sixthValue = cache.get("hellov2");
    var sixthSize = cache.size();

    cache.clear();

    return {
        "first": {
            "values": firstValue,
            "size": firstSize
        },
        "second": {
            "values": secondValue,
            "size": secondSize
        },
        "third": {
            "values": thirdValue,
            "size": thirdSize
        },
        "fourth": {
            "values": fourthValue,
            "size": fourthSize
        },
        "fifth": {
            "values": fifthValue,
            "size": fifthSize
        },
        "sixth": {
            "values": sixthValue,
            "size": sixthSize
        }
    };
}

/**
 * Thread.sleep() equivalent function
 * @param seconds Duration of seconds to sleep
 */
function sleep(seconds) {
    var e = new Date().getTime() + (seconds * 1000);
    while (new Date().getTime() <= e) {
    }
}
