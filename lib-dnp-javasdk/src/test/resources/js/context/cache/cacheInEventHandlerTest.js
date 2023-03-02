/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testBasicCacheOperations(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    context.instanceCache().createCache();
    console.log('** created cacheClient');

    var cache = context.instanceCache().getCache();
    console.log('size of the cache: ' + cache.size())

    // Put a couple items in the cache, one by one
    cache.put('hello-world:v1', 'abc');
    cache.put('good-morning:v1', 'xyz');
    cache.put('number', 5.0);
    cache.put('boolean', true);
    cache.put('object', {
        'foo': 'bar',
        'bool': false
    });

    // Get each item individually
    let cacheObj = cache.get('object');
    let firstValues = {
        'hello-world:v1': cache.get('hello-world:v1'),
        'good-morning:v1': cache.get('good-morning:v1'),
        'number': cache.get('number'),
        'boolean': cache.get('boolean'),
        'object': cacheObj,
        'object.foo': cacheObj.foo,
        'object.bool': cacheObj.bool
    };
    console.log('first values returned by the cache client: ' + JSON.stringify(firstValues));
    let firstSize = cache.size();

    // Remove one item
    cache.remove('good-morning:v1');

    // Attempt to get items again
    let secondValue1 = cache.get('hello-world:v1');
    let secondValue2 = cache.get('good-morning:v1');
    let secondValues = {
        'hello-world:v1': secondValue1,
        'good-morning:v1': secondValue2
    };
    console.log('second values returned by the cache client: ' + JSON.stringify(secondValues));
    let secondSize = cache.size();

    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValues,
            'size': firstSize
        },
        'second': {
            'values': secondValues,
            'size': secondSize
        },
        'endingSize': endingSize
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testBatchCacheOperations(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    context.instanceCache().createCache();
    console.log('** created cacheClient');

    var cache = context.instanceCache().getCache();
    console.log('size of the cache: ' + cache.size());

    // Perform batch put
    cache.put({
        'hello-world:v1': 'abc',
        'good-morning:v1': 'xyz',
        'goodbye:v1': 'zyx',
        'number': 5.0,
        'boolean': true,
        'object': {
            'foo': 'bar',
            'bool': false
        }
    });

    // Perform batch get
    let firstValues = cache.get(['hello-world:v1', 'good-morning:v1', 'goodbye:v1', 'number', 'boolean', 'object']);
    console.log('first values returned by the cache client: ' + JSON.stringify(firstValues));
    let firstSize = cache.size();

    // Perform batch remove
    cache.remove(['good-morning:v1', 'goodbye:v1']);

    // Perform batch get again
    let secondValues = cache.get(['hello-world:v1', 'good-morning:v1', 'goodbye:v1']);
    console.log('second values returned by the cache client: ' + JSON.stringify(secondValues));
    let secondSize = cache.size();

    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValues,
            'size': firstSize
        },
        'second': {
            'values': secondValues,
            'size': secondSize
        },
        'endingSize': endingSize
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheWithLoadFunction(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);

    let a = 0;
    context.instanceCache().createCache((param) => {
        a = a + 1;
        if (param == 'object') {
            return {
                'a': a
            };
        } else {
            return a + ' ' + param + ' Do Some Expensive operation';
        }
    });

    console.log('** created cacheClient');

    let cache = context.instanceCache().getCache();
    console.log('size of the cache: ' + cache.size());

    let firstValues = cache.get('hello-world:v1');
    console.log('values returned by the cache client: ' + firstValues);
    let firstSize = cache.size();

    // Add some different types to cache
    cache.put(1, 2);
    cache.put('abc', {'id': true})

    cache.remove('hello-world:v1');

    // Ensure different types put into cache were stored
    let secondValues = {
        'hello-world:v2': cache.get('hello-world:v2'),
        '1': cache.get(1),
        'abc': cache.get('abc'),
        'object': cache.get('object')
    }
    let secondSize = cache.size();

    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValues,
            'size': firstSize
        },
        'second': {
            'values': secondValues,
            'size': secondSize
        },
        'endingSize': endingSize
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheWithParameters(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);

    let size = 1.00;
    let duration = 6.00;
    let durationUnit = 'SECONDS';

    let cache = context.instanceCache().createCache(size, duration, durationUnit);
    console.log('size of the cache: ' + cache.size());

    cache.put('hello', 'v1');

    let firstValue = cache.get('hello');
    let firstSize = cache.size();
    sleep(duration);

    let secondValue = cache.get('hello');
    let secondSize = cache.size();

    cache.put('hellov2', 'v2');
    cache.put('hellov3', 'v3');

    let thirdValue = cache.get('hellov3');
    let thirdSize = cache.size();

    let fourthValue = cache.get('hellov2');
    let fourthSize = cache.size();

    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValue,
            'size': firstSize
        },
        'second': {
            'values': secondValue,
            'size': secondSize
        },
        'third': {
            'values': thirdValue,
            'size': thirdSize
        },
        'fourth': {
            'values': fourthValue,
            'size': fourthSize
        },
        'endingSize': endingSize
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheWithLoadFunctionAndParameters(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);

    let size = 2.00;
    let duration = 2.00;
    let durationUnit = 'SECONDS';
    context.instanceCache().createCache(size, duration, durationUnit, (param) => {
        let a = 1;
        sleep(duration);
        return a + ' ' + param + ' Do Some Expensive operation';
    });

    console.log('** created cacheClient');

    let cache = context.instanceCache().getCache();
    console.log('size of the cache: ' + cache.size());

    cache.put('hello', 'v1');
    sleep(duration);
    cache.put('hellov2', 'v2');
    sleep(duration);

    let firstValue = cache.get('hello-world:v1');
    console.log('values returned by the cache client: ' + firstValue);
    let firstSize = cache.size();

    let secondValue = cache.get('hello-world:v2');
    let secondSize = cache.size();

    let thirdValue = cache.get('hello');
    let thirdSize = cache.size();

    let fourthValue = cache.get('hellov2');
    let fourthSize = cache.size();

    cache.put('hellov3', 'v3');
    var fifthValue = cache.get('hellov3');
    var fifthSize = cache.size();

    var sixthValue = cache.get('hellov2');
    var sixthSize = cache.size();

    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValue,
            'size': firstSize
        },
        'second': {
            'values': secondValue,
            'size': secondSize
        },
        'third': {
            'values': thirdValue,
            'size': thirdSize
        },
        'fourth': {
            'values': fourthValue,
            'size': fourthSize
        },
        'fifth': {
            'values': fifthValue,
            'size': fifthSize
        },
        'sixth': {
            'values': sixthValue,
            'size': sixthSize
        },
        'endingSize': endingSize
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCacheOperationsWithComplexType(context, event) {
     console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
     console.log('** Hello from handleEvent: ' + event.message);
     context.instanceCache().createCache();
     console.log('** created cacheClient');

     var cache = context.instanceCache().getCache();
     console.log('size of the cache: ' + cache.size());

     const readContext = context.worldview().tldb().createReadContext();
     readContext.setKeyOnly(false);

     let stringKey1 = 'abc';
     let stringKey2 = 'def';
     let stringKey3 = 'ghi';
     let intKey = 10;
     let complexKey = {'id': 1};
     return context.worldview().tldb().getOne('xyz', readContext)
        .then(function (readResult) {
            cache.put(stringKey1, readResult);
            let differentComplexValue1 = {'attributes': {'messageId': 'xyz', 'message': 'hi'}};
            let differentComplexValue2 = {'attributes': {'messageId': 'zyx', 'message': 'sup'}};
            let intValue = 100;
            let stringValue = 'apt';

            // Put some complex objects in the cache
            cache.put({[stringKey2]: differentComplexValue1, [stringKey3]: intValue});
            cache.put(intKey, differentComplexValue2);
            cache.put(complexKey, stringValue);

            // Get items
            let firstValues = cache.get([stringKey1, stringKey2, stringKey3, intKey, complexKey]);
            console.log('values returned by the cache client: ' + firstValues);
            let firstSize = cache.size();

            // Remove items
            cache.remove([stringKey1, stringKey2, stringKey3, intKey, complexKey])
            let endingSize = cache.size();

            return {
                'first': {
                    'values': firstValues,
                    'size': firstSize
                },
                'endingSize': endingSize
            };
        });
 }

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheForWriteExpiry(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);

    let size = 2.00;
    let cacheDuration = 4.00
    let sleepDuration = 3.00;
    let durationUnit = 'SECONDS';
    context.instanceCache().createCache(size, 'TIME_AFTER_LAST_WRITE',
                                                    cacheDuration, durationUnit);

    console.log('** created write expiry cacheClient');
    let cache = context.instanceCache().getCache();
    console.log('size of the cache: ' + cache.size());

    cache.put('hello', 'v1');
    let firstValue = cache.get('hello');
    let firstSize = cache.size();
    cache.put('hellov2', 'v2');
    sleep(sleepDuration);

    let secondValue = cache.get('hellov2');
    let secondSize = cache.size();

    sleep(sleepDuration);
    let thirdValue = cache.get('hellov2');
    let thirdSize = cache.size();

    cache.put('hellov3', 'v3');
    let fourthValue = cache.get('hellov3');
    let fourthSize = cache.size();
    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValue,
            'size': firstSize
        },
        'second': {
            'values': secondValue,
            'size': secondSize
        },
        'third': {
            'values': thirdValue,
            'size': thirdSize
        },
        'fourth': {
            'values': fourthValue,
            'size': fourthSize
        },
        'endingSize': endingSize
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateCacheForAccessExpiry(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);

    let size = 3.00;
    let cacheDuration = 4.00
    let sleepDuration = 3.00;
    let durationUnit = 'SECONDS';
    context.instanceCache().createCache(size, 'TIME_AFTER_LAST_ACCESS',
                                                    cacheDuration, durationUnit);

    console.log('** created access expiry cacheClient');
    let cache = context.instanceCache().getCache();
    console.log('size of the cache: ' + cache.size());

    cache.put('hello', 'v1');
    let firstValue = cache.get('hello');
    let firstSize = cache.size();

    cache.put('hellov2', 'v2');
    sleep(sleepDuration);
    let secondValue = cache.get('hellov2');
    let secondSize = cache.size();

    sleep(sleepDuration);
    let thirdValue = cache.get('hello');
    let thirdSize = cache.size();

    cache.put('hellov3', 'v3');
    let fourthValue = cache.get('hellov2');
    let fourthSize = cache.size();
    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValue,
            'size': firstSize
        },
        'second': {
            'values': secondValue,
            'size': secondSize
        },
        'third': {
            'values': thirdValue,
            'size': thirdSize
        },
        'fourth': {
            'values': fourthValue,
            'size': fourthSize
        },
        'endingSize': endingSize
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testShouldNotCreateCacheForInvalidPolicy(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);

    let size = 2.00;
    let cacheDuration = 4.00
    let sleepDuration = 3.00;
    let durationUnit = 'SECONDS';
    context.instanceCache().createCache(size, 'INVALID_CACHE_EXPIRATION_POLICY',
                                                    cacheDuration, durationUnit);

    console.log('** created write expiry cacheClient');
}


/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testCreateWriteExpiryCacheWithLoadFunctionAndParameters(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);

    let size = 5.00;
    let cacheDuration = 4.00
    let sleepDuration = 3.00;
    let durationUnit = 'SECONDS';
    context.instanceCache().createCache(size, 'TIME_AFTER_LAST_WRITE', cacheDuration, durationUnit
                                                , (param) => {
                                                               let a = 1;
                                                               sleep(sleepDuration);
                                                               return a + ' ' + param + ' Do Some operation';
                                                         });

    console.log('** created write expiry loader cacheClient');

    let cache = context.instanceCache().getCache();
    console.log('size of the cache: ' + cache.size());

    cache.put('hello', 'v1');
    sleep(sleepDuration);
    cache.put('hellov2', 'v2');
    let firstValue = cache.get('hello-world:v1');
    console.log('values returned by the cache client: ' + firstValue);
    let firstSize = cache.size();
    sleep(sleepDuration);
    let secondValue = cache.get('hello-world:v2');
    let secondSize = cache.size();

    let thirdValue = cache.get('hello');
    let thirdSize = cache.size();
    sleep(sleepDuration);
    cache.put('hellov2', 'v2');
    let fourthValue = cache.get('hellov2');
    let fourthSize = cache.size();
    cache.clear();
    let endingSize = cache.size();

    return {
        'first': {
            'values': firstValue,
            'size': firstSize
        },
        'second': {
            'values': secondValue,
            'size': secondSize
        },
        'third': {
            'values': thirdValue,
            'size': thirdSize
        },
        'fourth': {
            'values': fourthValue,
            'size': fourthSize
        },
        'endingSize': endingSize
    };
}

function testCacheLoaderFromDifferentInvocationCreateCache(context, event) {

    const cache = context.instanceCache().createCache((key) => {
        console.log('** Loading cache value for key: ' + key);
        return "ValueFor:" + key;
    });

    return {
        'size': cache.size()
    };
}

function testCacheLoaderFromDifferentInvocationUseCache(context, event) {
    const key = event.message;
    const cache = context.instanceCache().getCache();

    // Get something from cache.  It will not exist, so the loader should kick in.
    const val1 = cache.get(key);

    // Update it and write it back to the cache.
    const val2 = "Updated-" + val1;
    cache.put(key, val2);

    // Get it again, loader should not kick in
    const val3 = cache.get(key);

    return {
        'val1': val1,
        'val2': val2,
        'val3': val3
    };
}

/**
 * Thread.sleep() equivalent function
 * @param seconds Duration of seconds to sleep
 */
function sleep(seconds) {
    let e = new Date().getTime() + (seconds * 1000);
    while (new Date().getTime() <= e) {
    }
}
