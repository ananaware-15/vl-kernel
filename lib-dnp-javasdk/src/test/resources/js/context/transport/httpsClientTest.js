/**
 * Test Post method
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testPost(context, event) {
    const host = event.host;
    const path = event.path;
    const data = event.data;
    console.log('** Executing HTTPS Request...');
    return context.transport().https().post(host, path, data)
        .then(function (resp) {
            console.log('***** Received response: ' + resp.statusCode);
            return {
                'statusCode': resp.statusCode,
                'reasonPhrase': resp.reasonPhrase,
                'headers': resp.headers,
                'contentLength': resp.entity.contentLength,
                'contentType': resp.entity.contentType,
                'rawContent': resp.entity.rawContent,
                'jsonContent': resp.entity.jsonContent,
                'headerValue': resp.headers.foo,
                'message': resp.entity.jsonContent.message
            };
        })
        .catch(function (err) {
            console.log('***** Got error: ' + err.name + ' : ' + err.message);
            throw err;
        })
}

/**
 * Test Post method with Custom Headers
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testPostCustomHeaders(context, event) {
    const host = event.host;
    const path = event.path;
    const data = event.data;
    const customHeaders = event.headers;
    console.log('** Executing HTTPS Request...');
    return context.transport().https().post(host, path, data, customHeaders)
        .then(function (resp) {
            console.log('***** Received response: ' + resp.statusCode);
            return {
                'statusCode': resp.statusCode,
                'reasonPhrase': resp.reasonPhrase,
                'headers': resp.headers,
                'contentLength': resp.entity.contentLength,
                'contentType': resp.entity.contentType,
                'rawContent': resp.entity.rawContent,
                'jsonContent': resp.entity.jsonContent,
                'headerValue': resp.headers.foo,
                'message': resp.entity.jsonContent.message
            };
        })
        .catch(function (err) {
            console.log('***** Got error: ' + err.name + ' : ' + err.message);
            throw err;
        })
}