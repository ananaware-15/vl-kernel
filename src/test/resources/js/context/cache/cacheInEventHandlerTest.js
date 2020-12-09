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

    const loadFunction = (param1) => {
        let a = 1;
        return a + param1;
    }

    context.instanceCacheClient().createCache(loadFunction);

    console.log("%%%%%%% created cacheClient");

    var cache = context.instanceCacheClient().getCache();
    console.log("size of the cache: " + cache.size());

    var firstValues = cache.get("hello-world:v1", "good-morning:v1"]);
    console.log("values returned by the cache client: " + firstValues);
    var firstSize = cache.size();

    // Perform batch remove
    cache.remove(["hello-world:v1", "good-morning:v1"]);
    var secondValues = cache.get(["hello-world:v1", "good-morning:v1"]);
    var secondSize = cache.size();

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


