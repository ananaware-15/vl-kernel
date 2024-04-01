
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

function work(ctx) {
    return new Promise((resolve, reject) => {
        const map = ctx.getMap();
        map.forEach((val, key) => ctx.log(`${key} = ${val}`));
        reject(new Error('This was supposed to crash...'));
    });
}

module.exports = {
    handleEvent
};
