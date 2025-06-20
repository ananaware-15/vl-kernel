/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    const s3 = context.worldview().tls3();

    switch (event.type) {
        case 'upsert':
            return await upsert(s3, event);

        case 'upsertWithS3Options':
            return await upsertWithS3Options(s3, event);

        case 'createVersionedFileAttachmentJson':
                    return await createVersionedFileAttachmentJson(s3, event);

        default:
            throw new Error('Invalid event type: ' + event.type);
    }

async function upsert(tls3, event) {
    let result = await tls3.upsert(event.s3Type, event.esType, event.key, event.data);
    return {
        'good': JSON.stringify(result),
        'eTag': result.eTag,
        'expiration': result.expiration,
        'versionId': result.versionId
    };
}

async function upsertWithS3Options(tls3, event) {
    let result = await tls3.upsert(event.s3Type, event.esType, event.key, event.data, event.s3Options);
    return {
        'good': JSON.stringify(result),
        'eTag': result.eTag,
        'expiration': result.expiration,
        'versionId': result.versionId
    };
}
async function createVersionedFileAttachmentJson(tls3, event) {
    let result = await tls3.createVersionedFileAttachmentJson(event.fileName, event.fileExtension, event.mimeType, event.s3FileReference, event.version, event.uploadedDateTime, event.uploadedByUser);
    return {
        'good': JSON.stringify(result)
    };
}
}
