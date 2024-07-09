
async function handleEvent(ctx) {
    ctx.log(`*** Enter handleEvent, starting sleep`);
    for (var i = 0; i < 10; i++) {
        await sleep(ctx, 10);
    }

    ctx.log(`*** Doing work`);
    return work(ctx);
}

async function sleep(ctx, ms) {
    await ctx.sleep(ms);
}

async function work(ctx) {
    return new Promise(async (resolve, reject) => {
        const map = ctx.getMap();
        map.forEach((val, key) => ctx.log(`${key} = ${val}`));
        await sleep(ctx, 1000);
        reject(new Error('This was supposed to crash...'));
    });
}

module.exports = {
    handleEvent
};
