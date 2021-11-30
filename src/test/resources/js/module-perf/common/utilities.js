/* eslint-disable no-unused-vars */
// import fs from 'fs';
// import { v4 as uuidv4 } from 'uuid';
import { dot } from 'dot-object';
import { jsSHA } from 'jssha';
import {
  cloneDeep as loCloneDeep,
  every as loEvery,
  filter as loFilter,
  find as loFind,
  findIndex as loFindIndex,
  findKey as loFindKey,
  forEach as loForEach,
  get as loGet,
  isUndefined as loIsUndefined,
  isNull as loIsNull,
  isArray as loIsArray,
  isEmpty as loIsEmpty,
  isBoolean as loIsBoolean,
  isPlainObject as loIsPlainObject,
  isNumber as loIsNumber,
  isString as loIsString,
  keys as loKeys,
  reduce as loReduce,
  set as loSet,
  some as loSome,
  upperFirst as loUpperFirst
} from 'lodash';

/// lodash wrappers ///////////////////
function cloneDeep (value) { return loCloneDeep(value); }

function every (collection, predicate) { return loEvery(collection, predicate); }

function filter (collection, predicate) { return loFilter(collection, predicate); }

function find (array, predicate, fromIndex) { return loFind(array, predicate, fromIndex); }

function findIndex (object, predicate) { return loFindIndex(object, predicate); }

function findKey (object, predicate) { return loFindKey(object, predicate); }

function forEach (collection, iteratee) { return loForEach(collection, iteratee); }

function get (object, path, defaultValue) { return loGet(object, path, defaultValue); }

function isEmpty (value) { return loIsEmpty(value); }

function isUndefined (value) { return loIsUndefined(value); }

function isNull (value) { return loIsNull(value); }

function isPlainObject (value) { return loIsPlainObject(value); }

function reduce (collection, iteratee, accumulator) { return loReduce(collection, iteratee, accumulator); }

function set (object, path, value) { return loSet(object, path, value); }

function some (collection, predicate) { return loSome(collection, predicate); }

function upperFirst (string) { return loUpperFirst(string); }

/// other common routines ///

/**
 * Generate a random string of given length
 * @param {Number} length - length of random string
 * @param {Boolean} lettersOnly - default is false, whether letters only
 * @return {String}
 */
function randomString (length, lettersOnly) {
  const result = [];
  const LETTERS = 'ABCDEFGHIJKLMNOPQRSTUVXYZabcdefghijklmnopqrstuvwxyz';
  const characters = lettersOnly ? LETTERS : '0123456789' + LETTERS;
  const charactersLength = characters.length;
  for (let i = 0; i < length; i++) {
    result.push(characters.charAt(Math.floor(Math.random() * charactersLength)));
  }
  return result.join('');
}

/**
 * Supports format string with %s or {0..N} or %%name%% tokens
 * For %s or {0..N} use array of arguments
 * For %%name%% use json object
 *
 * Examples:
 * format("The %s brown %s, ["quick", "fox"])
 * format("The {0} brown {1}, ["quick", "fox"])
 * format("The %%Q%% brown %%F%%, {q: 'quick', f: 'fox'})
 * @param str
 * @returns {*}
 */
function format (str) {
  // For holding remaining arguments
  let args;
  // Test pattern for named or numbered tokens
  // eslint-disable-next-line prefer-regex-literals
  const numbered = new RegExp(/{[a-zA-Z0-9]+}/);

  const generateRegex = (value, key) => {
    let reg;
    if (numbered.test(value)) {
      // Using named or numbered tokens
      reg = new RegExp('\\{' + key + '\\}', 'gmi');
    } else {
      // Assume sprintf like %s token
      // eslint-disable-next-line prefer-regex-literals
      reg = new RegExp(/%s/);
    }
    return reg;
  };

  if (arguments.length > 1) {
    // Have at least 2 arguments
    if (arguments.length === 2) {
      // Have exactly 2 arguments
      const temp = arguments[1];
      if (loIsArray(temp)) {
        args = temp;
      } else {
        // Not an array. If not a JSON object
        // then convert argument to an array
        if (loIsPlainObject(temp)) {
          args = temp;
        } else {
          args = [temp];
        }
      }
    } else {
      // Have more than 2 arguments
      // convert argument to an array
      args = [...arguments].slice(1);
    }
  } else {
    throw new Error('Not enough arguments supplied.');
  }

  return loReduce(
    args,
    function (acc, value, key) {
      const reg = generateRegex(str, key);
      acc = acc.replace(reg, value);
      return acc;
    },
    str
  );
}

function hash (message) {
  // eslint-disable-next-line new-cap
  const shaObj = new jsSHA('SHA-512', 'TEXT', { encoding: 'UTF8' });
  shaObj.update(message);
  return shaObj.getHash('HEX');
}

function checksum (value) {
  if (loIsString(value) || loIsNumber(value) || loIsBoolean()) {
    return hash(value);
  } else if (loIsArray(value) && loSome(value, o => loIsString(o) || loIsNumber(o) || loIsBoolean(o))) {
    // If top level array elements are primitives then order should matter
    // So hash the value as is
    return hash(value);
  } else {
    let dotted = {};
    dot.dot(value, dotted);

    const keys = loKeys(dotted);
    keys.sort();

    dotted = loReduce(keys, (acc, key) => {
      acc[key] = dotted[key];
      return acc;
    }, {});

    const str = JSON.stringify(dotted);
    return hash(str);
  }
}

/**
 * Compare two values for sorting
 * Performs an ascii or numerical sort
 *
 * @param path {string|array} the path at which to get value for comparing
 */
function compare (path) {
  return function (a, b) {
    const oa = loGet(a, path);
    const ob = loGet(b, path);
    if (oa < ob) {
      return -1;
    }
    if (oa > ob) {
      return 1;
    }
    return 0;
  };
}

/**
 * Given a number return 'ID' + number
 * @param i {number}
 * @return {string}
 */
function idGen (i) { return `ID${i}`; }

/**
 * Read a file
 * @param file {string} the full path to a file
 * @return {Promise<unknown>}
 */
// async function readFile (file) {
//   return new Promise((resolve, reject) => {
//     fs.readFile(file, 'utf8', (error, data) => {
//       if (error) {
//         reject(error);
//       } else {
//         resolve(data);
//       }
//     });
//   });
// }

/**
 * Wrapper around readFile that handles JSON files
 * @param file {string} the full path to a JSON file
 * @return {Promise<unknown>}
 */
// async function readJSONFile (file) {
//   return new Promise((resolve, reject) => {
//     return fs.readFile(file, 'utf8', (error, data) => {
//       if (error) {
//         reject(error);
//       } else {
//         try {
//           const json = JSON.parse(data);
//           resolve(json);
//         } catch (e) {
//           reject(error);
//         }
//       }
//     });
//   });
// }

/**
 * Traverse JSON and look for tokens "{{N}}"
 * Replace tokens with UUID
 * @param object {object} the JSON object
 * @return {Promise<*>}
 */
async function restoreTemplatedIDs (object) {
  const lookupTable = {};
  // eslint-disable-next-line no-unused-vars
  for (const [key, value, path, parent] of traverse(object)) {
    let matches;
    if ((matches = /{{(.*)}}/.exec(value)) !== null) {
      let id = find(lookupTable, (v, k) => matches[1] === k);
      if (!id) {
        // Add to lookup table
        id = uuid();
        lookupTable[matches[1]] = id;
      }
      // Update value at path
      set(object, path, id);
    }
  }
  return object;
}

/**
 * Create mustache like template token
 * @param value {string|number}
 * @return {string}
 */
function tokenGen (value) { return `{{${value}}}`; }

/**
 * Traverse all nodes of a json object
 * @param o {object} the json object
 * @param path
 * @return {any}
 */
function * traverse (o, path = []) {
  const clone = loCloneDeep(o);

  function * innerTraversal (o, path = []) {
    for (const i of Object.keys(o)) {
      const itemPath = path.concat(i);
      yield [i, o[i], itemPath, o];
      if (o[i] !== null && typeof (o[i]) === 'object') {
        // Going one step down in the object tree!!
        yield * innerTraversal(o[i], itemPath);
      }
    }
  }

  yield * innerTraversal(clone);
}

function * traverseEx (o) {
  const memory = new Set();
  const clone = loCloneDeep(o);

  function * innerTraversal (o, path = []) {
    if (memory.has(o)) {
      // Seen this object before, do not iterate it
      return;
    }
    // Add new object to our memory.
    memory.add(o);
    for (const i of Object.keys(o)) {
      const itemPath = path.concat(i);
      yield [i, o[i], itemPath, o];
      if (o[i] !== null && typeof (o[i]) === 'object') {
        // Going one step down in the object tree!!
        yield * innerTraversal(o[i], itemPath);
      }
    }
  }

  yield * innerTraversal(clone);
}

/**
 * Returns parsed JSON string or undefined
 * @param value {String}
 * @return {any|undefined}
 */
function tryParseJSON (value) {
  try {
    if (!value) return undefined;
    else if (loIsPlainObject(value)) return value;
    else return JSON.parse(value);
  } catch {
    return undefined;
  }
}

/**
 * Returns JSON as string or undefined
 * @param value {Object}
 * @return {string|undefined|*}
 */
function tryStringifyJSON (value) {
  try {
    if (!value) return undefined;
    else if (loIsString(value)) return value;
    else return JSON.stringify(value);
  } catch (err) {
    return undefined;
  }
}

// function uuid () { return uuidv4(); }
function uuid () {
  const lut = [];
  for (let i = 0; i < 256; i++) {
    lut[i] = (i < 16 ? '0' : '') + (i).toString(16);
  }
  const d0 = Math.random() * 0xffffffff | 0;
  const d1 = Math.random() * 0xffffffff | 0;
  const d2 = Math.random() * 0xffffffff | 0;
  const d3 = Math.random() * 0xffffffff | 0;
  return lut[d0 & 0xff] + lut[d0 >> 8 & 0xff] + lut[d0 >> 16 & 0xff] + lut[d0 >> 24 & 0xff] + '-' +
    lut[d1 & 0xff] + lut[d1 >> 8 & 0xff] + '-' + lut[d1 >> 16 & 0x0f | 0x40] + lut[d1 >> 24 & 0xff] + '-' +
    lut[d2 & 0x3f | 0x80] + lut[d2 >> 8 & 0xff] + '-' + lut[d2 >> 16 & 0xff] + lut[d2 >> 24 & 0xff] +
    lut[d3 & 0xff] + lut[d3 >> 8 & 0xff] + lut[d3 >> 16 & 0xff] + lut[d3 >> 24 & 0xff];
}

function isUndefinedOrEmpty (value) {
  return isUndefined(value) || isEmpty(value);
}

function isUndefinedOrNull (value) {
  return isUndefined(value) || isNull(value);
}

module.exports = {
  checksum,
  cloneDeep,
  compare,
  every,
  filter,
  find,
  findIndex,
  findKey,
  forEach,
  format,
  get,
  idGen,
  isEmpty,
  isUndefined,
  isNull,
  isUndefinedOrNull,
  isUndefinedOrEmpty,
  // readFile,
  // readJSONFile,
  reduce,
  restoreTemplatedIDs,
  set,
  some,
  tokenGen,
  traverse,
  tryParseJSON,
  upperFirst,
  uuid,
  randomString,
  tryStringifyJSON
};
