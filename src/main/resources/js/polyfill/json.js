/**
 *  Copyright 2014-2018 Red Hat, Inc.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License")
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
(function (JSON) {
  'use strict';

  const JsonArray = Java.type('io.vertx.core.json.JsonArray');
  const JsonObject = Java.type('io.vertx.core.json.JsonObject');
  const Instant = Java.type('java.time.Instant');

  // this will wrap the original function to handle Vert.x native types too
  const _stringify = JSON.stringify;
  const _parse = JSON.parse;

  // patch the original JSON object
  JSON.stringify = function (value, replacer, space) {
    if (value && Java.isJavaObject(value)) {
      if (value instanceof JsonArray || value instanceof JsonObject) {
        return value.encode();
      }
      if (value instanceof Instant) {
        return value.toString();
      }
    }
    //sanitizing the number values before calling _stringify
    sanitizeNumberValues(value)
    return _stringify(value, replacer, space);
  };

  //JSON.stringify does not know how to stringify a number that is a bigint or a java double with precision more than 1
  //if part of a graal ProxyObject.
  //Because of that we added this method that iterates over object values and converts the number values properly.
  function sanitizeNumberValues(obj){
    for(var key in obj) {
       var keyValue = obj[key];
       if(typeof keyValue === "object"){
         sanitizeNumberValues(keyValue);
       } else if(typeof keyValue === 'number'){
          if(Number.isInteger(keyValue)){
            obj[key] = Number.parseInt(keyValue);
          } else {
            obj[key] = Number.parseFloat(keyValue);
          }
       }
    }
  }

  // patch the original JSON object
  JSON.parse = function (text, reviver) {
    if (text && Java.isJavaObject(text)) {
      if (text instanceof JsonArray) {
        return text.getList();
      }
      if (text instanceof JsonObject) {
        return text.getMap();
      }
    }
    return _parse(text, reviver);
  };

  // enhancement that converts json to java native objects
  JSON.wrap = function (arg) {
    if (arg === null || arg === undefined) {
      return null;
    }

    if (Array.isArray(arg)) {
      return new JsonArray(arg);
    }

    if (typeof arg === 'object') {
      return new JsonObject(arg);
    }

    // fallback
    return arg;
  };
})(JSON);
