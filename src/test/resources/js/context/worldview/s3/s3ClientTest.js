/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    const s3 = context.worldview().s3();

    switch (event.type) {
        case 'doesObjectExist':
            return await doesObjectExist(s3, event);

        case 'headObject':
            return await headObject(s3, event);

        case 'getTags':
            return await getTags(s3, event);

        case 'getMetadata':
            return await getMetadata(s3, event);

        case 'getModeledObject':
            return await getModeledObject(s3, event);

        case 'getUnmodeledObjectAsBytes':
            return await getUnmodeledObjectAsBytes(s3, event);

        case 'getString':
            return await getString(s3, event);

        case 'putModeledObject':
            return await putModeledObject(s3, event);

        case 'putUnmodeledObjectAsBytes':
            return await putUnmodeledObjectAsBytes(s3, event);

        case 'putString':
            return await putString(s3, event);

        case 'updateModeledObject':
            return await updateModeledObject(s3, event);

        case 'updateUnmodeledObjectAsBytes':
            return await updateUnmodeledObjectAsBytes(s3, event);

        case 'updateString':
            return await updateString(s3, event);

        case 'list':
            return await list(s3, event);

        case 'listObjectVersions':
            return await listObjectVersions(s3, event);

        case 'deleteObject':
            return await deleteObject(s3, event);

        case 'deleteObjects':
            return await deleteObjects(s3, event);

        case 'deleteObjectV2':
            return await deleteObjectV2(s3, event);

        case 'deleteObjectsV2':
            return await deleteObjectsV2(s3, event);

        case 'presigned':
            return await presigned(s3, event);

        case 'putPresignedObject':
            return await putPresignedObject(s3, event);

        case 'createMultipartUpload':
            return await createMultipartUpload(s3, event);

        case 'uploadPart':
            return await uploadPart(s3, event);

        case 'completeMultipartUpload':
            return await completeMultipartUpload(s3, event);

        case 'abortMultipartUpload':
            return await abortMultipartUpload(s3, event);

        case 'generatePresignedUrl':
            return await generatePresignedUrl(s3, event);

        case 'generatePresignedUrlV2':
            return await generatePresignedUrlV2(s3, event);

        case 'copyObject':
            return await copyObject(s3, event);

        case 'copyPresignedUrlObject':
            return await copyPresignedUrlObject(s3, event);

        default:
            throw new Error('Invalid event type: ' + event.type);
    }
}

async function doesObjectExist(s3, event) {
    let result = await s3.doesObjectExist(event.s3Type, event.key);
    console.log('doesObjectExist: ' + result);
    return {
        'result': result
    };
}

async function headObject(s3, event) {
    let result = await s3.headObject(event.s3Type, event.key);
    console.log('headObject: ' + result);
    return {
        'result': result
    };
}

async function getTags(s3, event) {
    let result = await s3.getTags(event.s3Type, event.key);
    console.log('getTags: ' + result);
    return {
        'result': result
    };
}

async function getMetadata(s3, event) {
    let result = await s3.getMetadata(event.s3Type, event.key);
    console.log('getMetadata: ' + result);
    return {
        'result': result
    };
}

async function getModeledObject(s3, event) {
    let good = await s3.getModeledObject(event.s3Type, event.key);
    let bad = await s3.getModeledObject(event.s3Type, event.key + 'blah')
    return {
        'good': JSON.stringify(good),
        'bad': JSON.stringify(bad),
        'good.metadata.contentEncoding': good.contentEncoding,
        'good.metadata.contentLength': good.contentLength,
        'good.metadata.eTag': good.eTag,
        'good.data': good.data
    };
}

async function getUnmodeledObjectAsBytes(s3, event) {
    let buf = await s3.getUnmodeledObjectAsBytes(event.s3Type, event.key);
    let good = new Uint8Array(buf);
    let bad = await s3.getUnmodeledObjectAsBytes(event.s3Type, event.key + 'blah')
    return {
        'good': good,
        'good.contentAsString': String.fromCharCode.apply(null, good),
        'good.contentLength': buf.byteLength,
        'bad': String.fromCharCode.apply(null, new Uint8Array(bad))
    };
}

async function getString(s3, event) {
    let good = await s3.getString(event.s3Type, event.key);
    let bad = await s3.getString(event.s3Type, event.key + 'blah')
    return {
        'good': good,
        'bad': bad
    };
}

async function putModeledObject(s3, event) {
    let result = await s3.putModeledObject(event.s3Type, event.key, event.data);
    return {
        'good': JSON.stringify(result),
        'eTag': result.eTag,
        'expiration': result.expiration,
        'versionId': result.versionId
    };
}

async function putUnmodeledObjectAsBytes(s3, event) {
    var buf = new ArrayBuffer(event.data.length*2); // 2 bytes for each char
    var bufView = new Uint16Array(buf);
    for (var i=0, strLen=event.data.length; i<strLen; i++) {
        bufView[i] = event.data.charCodeAt(i);
    }
    let result = await s3.putUnmodeledObjectAsBytes(event.s3Type, event.key, bufView, event.s3Options);
    return {
        'good': JSON.stringify(result),
        'eTag': result.eTag,
        'expiration': result.expiration,
        'versionId': result.versionId,
        'dataToStore': String.fromCharCode.apply(null, bufView),
        's3Options': event.s3Options
    };
}

async function putString(s3, event) {
    let result = await s3.putString(event.s3Type, event.key, event.data);
    return {
        'good': JSON.stringify(result),
        'eTag': result.eTag,
        'expiration': result.expiration,
        'versionId': result.versionId
    };
}

async function updateModeledObject(s3, event) {
    let good = await s3.updateModeledObject(event.s3Type, event.key, event.data);
    var bad;
    try {
        bad = await s3.updateModeledObject(event.s3Type, event.key + 'blah', event.data);
    } catch (error) {
        bad = 'Error: ' + error
    }

    return {
        'good': JSON.stringify(good),
        'bad': bad,
        'eTag': good.eTag,
        'expiration': good.expiration,
        'versionId': good.versionId
    };
}

async function updateUnmodeledObjectAsBytes(s3, event) {
    var buf = new ArrayBuffer(event.data.length*2); // 2 bytes for each char
    var bufView = new Uint16Array(buf);
    for (var i=0, strLen=event.data.length; i<strLen; i++) {
        bufView[i] = event.data.charCodeAt(i);
    }
    let good = await s3.updateUnmodeledObjectAsBytes(event.s3Type, event.key, bufView, event.s3Options);
    try {
            bad = await s3.updateUnmodeledObjectAsBytes(event.s3Type, event.key + 'blah', bufView, event.s3Options);
        } catch (error) {
            bad = 'Error: ' + error
        }
    return {
        'good': JSON.stringify(good),
        'bad': bad,
        'eTag': good.eTag,
        'expiration': good.expiration,
        'versionId': good.versionId,
        'dataToStore': String.fromCharCode.apply(null, bufView),
        's3Options': event.s3Options
    };
}

async function updateString(s3, event) {
    let good = await s3.updateString(event.s3Type, event.key, event.data);
    var bad;
    try {
        bad = await s3.updateString(event.s3Type, event.key + 'blah', event.data);
    } catch (error) {
        bad = 'Error: ' + error
    }

    return {
        'good': JSON.stringify(good),
        'bad': bad,
        'eTag': good.eTag,
        'expiration': good.expiration,
        'versionId': good.versionId
    };
}

async function list(s3, event) {
    let initial = await s3.listObjects(event.s3Type, event.key, event.s3Options);
    let next = await s3.listNextBatchOfObjects(event.s3Type, event.key, initial.continuationToken, event.s3Options);

    return {
        'initial': JSON.stringify(initial),
        'next': JSON.stringify(next),
        'initial.contents[0].ownerId': initial.contents[0].ownerId,
        'next.contents[0].ownerId': next.contents[0].ownerId
    };
}

async function listObjectVersions(s3, event) {
    let initial = await s3.listObjectVersions(event.s3Type, event.key, event.s3Options);

    return {
        'good': JSON.stringify(initial)
    };
}

async function deleteObject(s3, event) {
    let good = await s3.deleteObject(event.s3Type, event.key);
    var bad;
    try {
        bad = await s3.deleteObject(event.s3Type, event.key + 'blah');
    } catch (error) {
        bad = 'Error: ' + error
    }

    return {
        'good': good,
        'bad': bad
    };
}

async function deleteObjects(s3, event) {
    let good = await s3.deleteObjects(event.s3Type, event.keys);
    var bad;
    try {
        let badKeys = [event.keys[0] + 'blah'];
        bad = await s3.deleteObjects(event.s3Type, badKeys);
    } catch (error) {
        bad = 'Error: ' + error
    }

    return {
        'good': good,
        'bad': bad
    };
}

async function deleteObjectV2(s3, event) {
    let good = await s3.deleteObjectV2(event.s3Type, event.key);
    var bad;
    try {
        bad = await s3.deleteObjectV2(event.s3Type, event.key + 'blah');
    } catch (error) {
        bad = 'Error: ' + error
    }

    return {
        'good': good,
        'bad': bad
    };
}

async function deleteObjectsV2(s3, event) {
    let good = await s3.deleteObjectsV2(event.s3Type, event.keys);
    var bad;
    try {
        let badKeys = [event.keys[0] + 'blah'];
        bad = await s3.deleteObjectsV2(event.s3Type, badKeys);
    } catch (error) {
        bad = 'Error: ' + error
    }

    return {
        'good': good,
        'bad': bad
    };
}

async function presigned(s3, event) {
    let url = await s3.getPresignedUrl(event.s3Type, event.key, 10, event.s3Options);
    var obj;
    try {
        obj = await s3.getPresignedObjectBytes(url);
    } catch (error) {
        obj = error;
    }

    return {
        'url': url,
        'obj': new Uint8Array(obj)
    };
}

async function putPresignedObject(s3, event) {
    let url = await generatePresignedUrl(s3, event);
    var good;
    var bad;
    try {
        var buf = new ArrayBuffer(event.data.length*2); // 2 bytes for each char
        var bufView = new Uint16Array(buf);
        for (var i=0, strLen=event.data.length; i<strLen; i++) {
            bufView[i] = event.data.charCodeAt(i);
        }
        good = await s3.putPresignedObjectBytes(url, bufView);
    } catch (error) {
        bad = error;
    }

    return {
        'url': url,
        'bad': bad,
        'good': JSON.stringify(good),
        'statusCode': good.statusCode,
        'httpBody': good.httpBody
    };
}

async function createMultipartUpload(s3, event) {
    let good = await s3.createMultipartUpload(event.s3Type, event.key);
    return {
        'good': JSON.stringify(good),
        'abortDate': good.abortDate,
        'abortRuleId': good.abortRuleId,
        'bucket': good.bucket,
        'key': good.key,
        'requestCharged': good.requestCharged,
        'serverSideEncryption': good.serverSideEncryption,
        'sseCustomerAlgorithm': good.sseCustomerAlgorithm,
        'sseCustomerKeyMD5': good.sseCustomerKeyMD5,
        'uploadId': good.uploadId
    };
}

async function uploadPart(s3, event) {
    let good = await s3.uploadPart(event.s3Type, event.key, event.buffer, event.partNumber, event.uploadId);
    return {
        'good': JSON.stringify(good),
        'partNumber': good.partNumber,
        'eTag': good.eTag
    };
}

async function completeMultipartUpload(s3, event) {
    let good = await s3.completeMultipartUpload(event.s3Type, event.key, event.parts, event.uploadId);
    return {
        'good': JSON.stringify(good),
        'location': good.location,
        'key': good.key,
        'expiration': good.expiration,
        'eTag': good.eTag,
        'serverSideEncryption': good.serverSideEncryption,
        'versionId': good.versionId,
        'ssekmsKeyId': good.ssekmsKeyId,
        'requestCharged': good.requestCharged
    };
}

async function abortMultipartUpload(s3, event) {
    let good = await s3.abortMultipartUpload(event.s3Type, event.key, event.uploadId);
    return {
        'good': JSON.stringify(good),
        'requestCharged': good.requestCharged
    };
}

async function generatePresignedUrl(s3, event) {
    let request = {
        s3Type: 'DYNAMIC',
        keyRelative: 'testObject',
        signatureValidityInMins: 10,
        urlParams: {
            contentDisposition: 'contentDisposition',
            contentType: 'contentType'
        }
    };
    let presignedUrl = await s3.generatePresignedUrl(event.requestType, request);
    return presignedUrl;
}

async function generatePresignedUrlV2(s3, event) {
    let request = {
        s3Type: 'DYNAMIC',
        keyRelative: 'testObject',
        signatureValidityInMins: 10,
        urlParams: {
            contentDisposition: 'contentDisposition',
            contentType: 'contentType'
        }
    };
    let presignedUrl = await s3.generatePresignedUrlV2(event.requestType, request);
    return presignedUrl;
}

async function copyObject(s3, event) {
    let good = await s3.copyObject(event.sourceS3Type, event.sourceKeyRelative,
                                   event.destinationS3Type, event.destinationKeyRelative);
    return {
        'good': good
    };
}

async function copyPresignedUrlObject(s3, event) {
    let good = await s3.copyPresignedUrlObject(event.sourcePresignedUrl,
                                   event.destinationS3Type, event.destinationKeyRelative);
    return {
        'good': good
    };
}