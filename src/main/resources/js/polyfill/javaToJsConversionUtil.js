/**
 * A helper function that create an ArrayBuffer out of a ByteBuffer.
 *
 * @param {ByteBuffer} byteBuffer - The ByteBuffer to be transformed
 * @returns ArrayBuffer
 */
function _byteBufferToArrayBuffer(byteBuffer) {
    return new ArrayBuffer(byteBuffer);
}

/**
 * A helper function that converts a Java list into a JavaScript array.
 */
function _toArray(list) {
    return Array.from(list);
}