/**
 * A helper function that create an ArrayBuffer out of a ByteBuffer.
 *
 * @param {ByteBuffer} byteBuffer - The ByteBuffer to be transformed
 * @returns ArrayBuffer
 */
 function _byteBufferToArrayBuffer(byteBuffer) {
    return new ArrayBuffer(byteBuffer);
}
