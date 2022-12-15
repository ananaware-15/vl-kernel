function testTrace(context) {
    context.log().trace('Hello trace');
    context.log().trace('Hello trace format', 'trace');
    context.log().trace('Hello trace double format', 'trace1', 'trace2');
    context.log().trace('Hello trace variable format', 'trace1', 'trace2', 'trace3');
    context.log().trace('Hello trace exception', new Error('Bad things for trace'));
    context.log().trace(() => 'Hello trace supplier');

    return {
        'enabled': context.log().isTraceEnabled()
    }
}

function testDebug(context) {
    context.log().debug('Hello debug');
    context.log().debug('Hello debug format', 'debug');
    context.log().debug('Hello debug double format', 'debug1', 'debug2');
    context.log().debug('Hello debug variable format', 'debug1', 'debug2', 'debug3');
    context.log().debug('Hello debug exception', new Error('Bad things for debug'));
    context.log().debug(() => 'Hello debug supplier');
    console.debug('Console debug');

    return {
        'enabled': context.log().isDebugEnabled()
    }
}

function testInfo(context) {
    context.log().info('Hello info');
    context.log().info('Hello info format', 'info');
    context.log().info('Hello info double format', 'info1', 'info2');
    context.log().info('Hello info variable format', 'info1', 'info2', 'info3');
    context.log().info('Hello info exception', new Error('Bad things for info'));
    context.log().info(() => 'Hello info supplier');
    console.info('Console info');
    console.log('Console log');

    return {
        'enabled': context.log().isInfoEnabled()
    }
}

function testWarn(context) {
    context.log().warn('Hello warn');
    context.log().warn('Hello warn format', 'warn');
    context.log().warn('Hello warn double format', 'warn1', 'warn2');
    context.log().warn('Hello warn variable format', 'warn1', 'warn2', 'warn3');
    try {
        doWork('warn');
    } catch (err) {
        context.log().warn('Hello warn exception', err);
    }
    context.log().warn(() => 'Hello warn supplier');
    console.warn('Console warn');

    return {
        'enabled': context.log().isWarnEnabled()
    }
}

function testError(context) {
    context.log().error('Hello error');
    context.log().error('Hello error format', 'error');
    context.log().error('Hello error double format', 'error1', 'error2');
    context.log().error('Hello error variable format', 'error1', 'error2', 'error3');
    try {
        doWork('error');
    } catch (err) {
        context.log().error('Hello error exception', err);
    }
    console.error('Console error');
    console.error(new Error('Console error exception'));

    return {
        'enabled': context.log().isErrorEnabled()
    }
}

function testBusinessContext(context, event) {
    let initialBusinessContext = context.log().getBusinessContext();
    context.log().addBusinessContext("key1", "value1");
    let addOneToBusinessContext = context.log().getBusinessContext();
    const map1 = new Map();
    map1.set("key2", "value2");
    map1.set("key3", "value3");
    map1.set("key4", "value4");
    map1.set("key5", "value5");
    context.log().addBusinessContext(map1);
    const busCtx = {
      'key2': 'value2',
      'key3': 'value3',
      'key4': 'value4',
      'key5': 'value5'
    };
    context.log().addBusinessContext(busCtx);
    context.log().info("ohh Wow, business context in show!!!");
    let addMultiToBusinessContext = context.log().getBusinessContext();
    context.log().removeBusinessContext("key2");
    let removeOneBusinessContext = context.log().getBusinessContext();
    context.log().removeBusinessContext(["key3","key5"]);
    let removeMultiToBusinessContext = context.log().getBusinessContext();
    context.log().clearBusinessContext();
    let clearedBusinessContext = context.log().getBusinessContext();
    context.log().info("ohh Nooo, business context gone!!!");

    return {
        'initialBusinessContext': initialBusinessContext,
        'addOneToBusinessContext': addOneToBusinessContext,
        'addMultiToBusinessContext': addMultiToBusinessContext,
        'removeOneBusinessContext': removeOneBusinessContext,
        'removeMultiToBusinessContext': removeMultiToBusinessContext,
        'clearedBusinessContext': clearedBusinessContext
    };
}

function doWork(test) {
    doMoreWork(test);
}

function doMoreWork(test) {
    throw new Error('Bad things for ' + test);
}
