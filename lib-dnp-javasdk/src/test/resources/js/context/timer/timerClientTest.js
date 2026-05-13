/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    context.log().debug(`Running test ${event.testName}`);

    switch (event.testName) {
        case 'testSchedulePeriodicTask':
            return testSchedulePeriodicTask(context, event);
        case 'testSchedulePeriodicTask2':
            return testSchedulePeriodicTask2(context, event);
        case 'testTimer':
            return testTimer(context, event);
        case 'testTimerWithPromise':
            return testTimerWithPromise(context, event);
        case 'testTimerWithInvalidCallback':
            return testTimerWithInvalidCallback(context, event);
        case 'testCancelTimer':
            return testCancelTimer(context, event);
        case 'testGlobalSetInterval':
            return testGlobalSetInterval(context, event);
        case 'testGlobalSetTimeout':
            return testGlobalSetTimeout(context, event);
        case 'testGlobalSetImmediate':
            return testGlobalSetImmediate(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

function testSchedulePeriodicTask(context, event) {
    let count = 0
    let timerId = context.timer().schedulePeriodicTask(event.initialDelay, ctx => {
        let now = new Date().getTime();
        ctx.log().info(`Periodic callback count=${count} now={}`, now);
        count++;
    });

    return {
        'timerId': timerId
    };
}

function testSchedulePeriodicTask2(context, event) {
    let count = 0
    let timerId = context.timer().schedulePeriodicTask(event.initialDelay, event.periodicDelay, ctx => {
        let now = new Date().getTime();
        ctx.log().info(`Periodic2 callback count=${count} now={}`, now);
        count++;
    });

    return {
        'timerId': timerId
    };
}

function testTimer(context, event) {

    let timerId = context.timer().timer(event.initialDelay, ctx => {
        ctx.log().info(`Timer callback for ${event.testName}`);
        ctx.timer().timer(event.initialDelay + 1, logMessage);
    });

    return {
        'timerId': timerId
    };
}

function testTimerWithPromise(context, event) {
    let timerId = context.timer().timer(event.initialDelay, async ctx => {
        ctx.log().info(`Timer callback for ${event.testName}`);

        let start = Date.now();
        const exists = await ctx.worldview().s3().doesObjectExist('DYNAMIC', 'foo.bar');
        let diff = Date.now() - start;
        ctx.log().warn(`doesObjectExist (${exists}):${diff}`);

        start = Date.now();
        await new Promise(resolve => setTimeout(resolve, event.periodicDelay));
        diff = Date.now() - start;
        ctx.log().warn(`Sleep:${diff}`);
    });

    return {
        'timerId': timerId
    };
}

function testTimerWithInvalidCallback(context, event) {
    const errors = [];
    try {
        context.timer().timer(event.initialDelay, event.callback);  // event.callback doesn't exist
    } catch (e) {
        errors.push({name: e.name, message: e.message});
    }

    return {
        'errors': errors
    };
}

function testCancelTimer(context, event) {
    let timerToCancelId = context.timer().timer(event.periodicDelay, ctx => {
        ctx.log().info(`Timer callback for ${event.testName}`);
    });

    let cancelTimerId = context.timer().timer(event.initialDelay, ctx => {
        let cancelTimerSuccess = ctx.timer().cancelTimer(timerToCancelId);
        ctx.log().info(`Cancel timer ${timerToCancelId}: ${cancelTimerSuccess}`);
    });

    return {
        'timerToCancelId': timerToCancelId,
        'cancelTimerId': cancelTimerId
    };
}

function testGlobalSetInterval(context, event) {
    let count = 0
    let timerId = setInterval(() => {
        let now = new Date().getTime();
        context.log().info(`setInterval callback count=${count} now={}`, now);
        count++;
    }, event.initialDelay);

    return {
        'timerId': timerId
    };
}

function testGlobalSetTimeout(context, event) {

    let timerId = setTimeout(() => {
        context.log().info(`setTimeout callback for ${event.testName}`);
        setTimeout(() => logMessage(context), event.initialDelay + 1);
    }, event.initialDelay);

    return {
        'timerId': timerId
    };
}

function testGlobalSetImmediate(context, event) {
    let timerId = setImmediate(() => context.log().info(`setImmediate callback for ${event.testName}`))

    return {
        'timerId': timerId
    };
}

function logMessage(context) {
    context.log().info('Timer callback logMessage');
}
