import { BadRequestError } from '@tracelink/lib-commons/errors';

async function testArrayBuffer(ctx) {
    ctx.log('testArrayBuffer');
    try {
        const value = await ctx.getValue();
        const view = new Int8Array(value);
        ctx.log(`Success: ${view.length} [${view}]`);
        return {
            e0: view[0],
            e5: view[5]
        };
    } catch (err) {
        handleError(ctx, err);
    }
}

async function testBoolean(ctx) {
    ctx.log('testBoolean');
    try {
        const value = await ctx.getValue();
        ctx.log(`Success: ${value}`);
        return {
            value: value
        };
    } catch (err) {
        handleError(ctx, err);
    }
}

async function testEmpty(ctx) {
    ctx.log('testEmpty');
    try {
        const value = await ctx.getValue();
        ctx.log(`Success: ${value}`);
        return {
            value: value
        };
    } catch (err) {
        handleError(ctx, err);
    }
}

async function testObject(ctx) {
    ctx.log('testObject');
    try {
        const value = await ctx.getValue();
        ctx.log(`Success: ${value.id} ${value.name} ${JSON.stringify(value)}`);
        return {
            id: value.id,
            name: value.name,
            map: value.map,
            embedded: value.map["0"],
            special: value.map["0"].map["0"],
            value: value
        };
    } catch (err) {
        handleError(ctx, err);
    }
}

async function testJson(ctx) {
    ctx.log('testJson');
    try {
        const value = await ctx.getValue();
        ctx.log(`Success: ${value.id} ${value.name} ${JSON.stringify(value)}`);
        return {
            id: value.id,
            name: value.name,
            value: value
        };
    } catch (err) {
        handleError(ctx, err);
    }
}

async function testString(ctx) {
    ctx.log('testString');
    try {
        const value = await ctx.getValue();
        ctx.log(`Success: ${value}`);
        return {
            value: value
        };
    } catch (err) {
        handleError(ctx, err);
    }
}

function handleError(ctx, err) {
    ctx.log(`Error (${err instanceof BadRequestError}): ${err.name}: ${err.message}`);
    ctx.log(err.stack);
    throw err;
}

module.exports = {
    testArrayBuffer,
    testBoolean,
    testEmpty,
    testObject,
    testJson,
    testString
};
