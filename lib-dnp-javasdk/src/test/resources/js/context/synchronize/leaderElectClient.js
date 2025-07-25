/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    context.log().debug(`Running test ${event.testName}`);

    switch (event.testName) {
        case 'testAcquire':
            return await testAcquire(context, event);
        default:
            throw new Error(`Invalid test ${event.testName}`);
    }
}

async function testAcquire(context, event) {
    let logger = context.log();
    let leaderElectClient = context.synchronization().leader(event.leaderName)
            .addElectionListener(() => logger.info('Listener 1'))
            .addElectionListener(() => logger.info('Listener 2'))
            .addListener({
                onAcquired: function (name) {
                    logger.info(`onAcquired ${name}`);
                },
                onLost: function (name) {
                    logger.info(`onLost ${name}`);
                }
            })
            .tryAcquire();

    await waitForLeadership(leaderElectClient);
    let beforeClose = leaderElectClient.isLeader();

    leaderElectClient.close();
    let afterClose = leaderElectClient.isLeader();

    return {
        'leaderBeforeClose': beforeClose,
        'leaderAfterClose': afterClose
    };
}

async function waitForLeadership(leaderElectClient) {
    let count = 0;
    const maxCount = 10;
    let isLeader = false;
    do {
        await sleep(500);
        isLeader = leaderElectClient.isLeader();
    } while (!isLeader && (++count < maxCount));

    return isLeader;
}

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}
