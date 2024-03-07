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
(function (global, vertx) {
  'use strict';

  const io = global.io;

  global.global = global

  global.process = {
    env: new Proxy({}, {
      get: function (obj, prop) {
        return io.getenv(prop);
      }
    }),
    engine: 'graaljs',

    nextTick: function (callback) {
      setImmediate(callback);
    },

    stdout: io.out(),
    stderr: io.err(),
    stdin: io.in(),
    // non standard
    properties: new Proxy({}, {
      set: function (obj, prop, value) {
        if (typeof prop !== 'string') {
          throw new TypeError('Property name must be a String');
        }
        return io.setProperty(prop, value);
      },
      get: function (obj, prop) {
        if (typeof prop !== 'string') {
          throw new TypeError('Property name must be a String');
        }
        return io.getProperty(prop);
      }
    })
  };

})(this, vertx);
