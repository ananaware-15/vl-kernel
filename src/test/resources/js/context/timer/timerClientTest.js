/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    switch (event.testName) {
        case 'testTimer':
            return testTimer(context, event);
        case 'testCancelTimer':
            return testCancelTimer(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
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

function logMessage(context) {
    context.log().info('Timer callback logMessage');
}
