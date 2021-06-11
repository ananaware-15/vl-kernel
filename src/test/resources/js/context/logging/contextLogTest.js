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

function doWork(test) {
    doMoreWork(test);
}

function doMoreWork(test) {
    throw new Error('Bad things for ' + test);
}
