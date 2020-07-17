function testTrace(context) {
    context.log().trace('Hello trace');
    context.log().trace('Hello trace format', 'trace');
    context.log().trace('Hello trace double format', 'trace1', 'trace2');
    context.log().trace('Hello trace variable format', 'trace1', 'trace2', 'trace3');
    context.log().trace('Hello trace exception', new Error('Bad things for trace'));

    var data = {
        'enabled': context.log().isTraceEnabled()
    };

    return new Promise((resolve, reject) => {
        setTimeout(function() {
            resolve(data);
        }, 0);
    });
}

function testDebug(context) {
    context.log().debug('Hello debug');
    context.log().debug('Hello debug format', 'debug');
    context.log().debug('Hello debug double format', 'debug1', 'debug2');
    context.log().debug('Hello debug variable format', 'debug1', 'debug2', 'debug3');
    context.log().debug('Hello debug exception', new Error('Bad things for debug'));
    console.debug('Console debug');

    var data = {
        'enabled': context.log().isDebugEnabled()
    };

    return new Promise((resolve, reject) => {
        setTimeout(function() {
            resolve(data);
        }, 0);
    });
}

function testInfo(context) {
    context.log().info('Hello info');
    context.log().info('Hello info format', 'info');
    context.log().info('Hello info double format', 'info1', 'info2');
    context.log().info('Hello info variable format', 'info1', 'info2', 'info3');
    context.log().info('Hello info exception', new Error('Bad things for info'));
    console.info('Console info');
    console.log('Console log');

    var data = {
        'enabled': context.log().isInfoEnabled()
    };

    return new Promise((resolve, reject) => {
        setTimeout(function() {
            resolve(data);
        }, 0);
    });
}

function testWarn(context) {
    context.log().warn('Hello warn');
    context.log().warn('Hello warn format', 'warn');
    context.log().warn('Hello warn double format', 'warn1', 'warn2');
    context.log().warn('Hello warn variable format', 'warn1', 'warn2', 'warn3');
    context.log().warn('Hello warn exception', new Error('Bad things for warn'));
    console.warn('Console warn');

    var data = {
        'enabled': context.log().isWarnEnabled()
    };

    return new Promise((resolve, reject) => {
        setTimeout(function() {
            resolve(data);
        }, 0);
    });
}

function testError(context) {
    context.log().error('Hello error');
    context.log().error('Hello error format', 'error');
    context.log().error('Hello error double format', 'error1', 'error2');
    context.log().error('Hello error variable format', 'error1', 'error2', 'error3');
    context.log().error('Hello error exception', new Error('Bad things for error'));
    console.error('Console error');
    console.error(new Error('Console error exception'));

    var data = {
        'enabled': context.log().isErrorEnabled()
    };

    return new Promise((resolve, reject) => {
        setTimeout(function() {
            resolve(data);
        }, 0);
    });
}
