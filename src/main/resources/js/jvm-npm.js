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
// Since we intend to use the Function constructor.
(function (global) {
    'use strict';

    function Module(id, parent, io) {
        this.id = id;
        this.parent = parent;
        this.children = [];
        this.filename = id.toString();
        this.loaded = false;
        this.io = io

        Object.defineProperty(this, 'exports', {
            get: function () {
                return this._exports;
            }.bind(this),
            set: function (val) {
                Require.cache[this.filename] = val;
                this._exports = val;
            }.bind(this)
        });
        this.exports = {};

        if (this.parent && this.parent.children) {
            this.parent.children.push(this);
        }

        this.require = function (id) {
            return Require(id, this);
        }.bind(this);
    }

    Module.createRoot = function createRoot(moduleIo) {
        global.root = new Module('<root>', undefined, moduleIo)

    }

    Module._loadMain = function _loadMain(uri, body) {
        const module = new Module(uri, global.root);
        const dir = global.root.io.getParent(uri);
        let sourceURL = '<unknown>';

        switch (global.root.io.uriGetScheme(uri)) {
            case 'jar':
                sourceURL = global.root.io.uriGetPath(uri).substr(1);
                break;
            case 'file':
                sourceURL = global.root.io.uriGetPath(uri);
                break;
        }

        // Clear require cache before loading module
        Require.cache = {};

        // wrap the module with a eval statement instead of Function object so we
        // can preserve the correct line numbering during exceptions
        const func = load({
            script: '(function (exports, require, module, __filename, __dirname) {\n' + body + '\n});',
            name: sourceURL
        });

        func.apply(module, [module.exports, module.require, module, module.filename, dir]);
        module.loaded = true;
        module.main = true;
        return module.exports;
    };

    Module._loadScript = function _loadScript(name, body) {
        const module = new Module(name, global.root);
        // wrap the module with a eval statement instead of Function object so we
        // can preserve the correct line numbering during exceptions
        const func = load({
            script: '(function (exports, require, module, __filename, __dirname) {\n' + body + '\n});',
            name: name
        });

        func.apply(module, [module.exports, module.require, module, module.filename, global.root.io.getCwd()]);
        module.loaded = true;
        module.main = true;
        return module.exports;
    };

    Module._load = function _load(uri, parent, main) {
        const module = new Module(uri, parent);
        const body = global.root.io.readFile(uri, !!main);
        const dir = global.root.io.getParent(uri);

        let sourceURL = '<unknown>';

        switch (global.root.io.uriGetScheme(uri)) {
            case 'jar':
                sourceURL = global.root.io.uriGetPath(uri).substr(1);
                break;
            case 'file':
                sourceURL = global.root.io.uriGetPath(uri);
                break;
        }

        // wrap the module with a eval statement instead of Function object so we
        // can preserve the correct line numbering during exceptions
        const func = load({
            script: '(function (exports, require, module, __filename, __dirname) { ' + body + '\n});',
            name: sourceURL
        });

        func.apply(module, [module.exports, module.require, module, module.filename, dir]);
        module.loaded = true;
        module.main = main;
        return module.exports;
    };

    Module.runMain = function runMain(main) {
        const uri = Require.resolve(main);

        if (!uri) {
            throw new ModuleError('Module "' + main + '" was not found', 'MODULE_NOT_FOUND');
        }
        return Module._load(uri, undefined, true, undefined);
    };

    function Require(id, parent) {
        if (global[id]) {
            return global[id]
        }

        const uri = Require.resolve(id, parent);

        if (!uri) {
            throw new ModuleError('Module "' + id + '" was not found', 'MODULE_NOT_FOUND');
        }

        if (Require.cache[uri]) {
            return Require.cache[uri];
        } else if (global.root.io.uriGetPath(uri).endsWith('.js')) {
            return Module._load(uri, parent);
        } else if (global.root.io.uriGetPath(uri).endsWith('.json')) {
            return loadJSON(uri);
        }
    }

    Require.resolve = function (id, parent) {
        const roots = findRoots(parent);
        let start = id.substring(0, 2);
        for (let i = 0; i < roots.length; ++i) {
            let root = roots[i];
            if (root) {
                let result;
                try {
                    // node_modules do not start with a prefix
                    if (start !== './' && start !== '..') {
                        result = resolveAsNodeModule(id, root);
                    } else {
                        const jsResolve = resolveAsFile(id, root, '.js')
                        const jsonResolve = resolveAsFile(id, root, '.json')
                        const dirResolve = resolveAsDirectory(id, root);

                        result = jsResolve || jsonResolve || dirResolve;
                    }
                } catch (ex) {
                    throw new ModuleError('Module "' + id + '" was not found', 'MODULE_NOT_FOUND');
                }

                if (result) {
                    return result;
                }
            }
        }
        return false;
    };

    function findRoots(parent) {
        if (!parent || !parent.id) {
            return Require.paths();
        }

        // always prepend the current parent dir
        return [global.root.io.uriResolve(parent.id, '.')].concat(Require.paths());
    }

    function parsePaths(prefix, paths, suffix) {

        const out = [];
        if (!paths) {
            return out;
        }

        const separator = ':';

        // append the desired prefix, suffix
        paths.split(separator).forEach(function (p) {
            if (p) {
                // all paths need to be absolute
                if (p.indexOf('./') === 0) {
                    let cwd = global.root.io.getCwd();
                    if (cwd.length > 0) {
                        if (cwd[cwd.length - 1] !== '/') {
                            cwd += '/';
                        }
                    }
                    p = cwd + p.substr(2);
                }
                out.push((prefix || '') + p + (suffix || ''));
            }
        });

        return out;
    }

    Require.paths = function () {
        let r = []
            // current working dir
            .concat(parsePaths('file://', global.root.io.getCwd()))
            // classpath resources
            // do this before root so that internal modules such as 'uuid' are found before NPM packages of the same
            .concat('jar://')
            // module root directory
            .concat(parsePaths('file://', global.root.io.getRootDirectory()))
            .concat(parsePaths('file://', global.root.io.getAdditionalModuleLoadDirectory()))

        return r;
    };

    Require.cache = {};
    Require.extensions = {};
    // extension (non standard)
    Require.alias = {};

    global.require = Require;

    function loadJSON(uri) {
        const json = JSON.parse(global.root.io.readFile(uri));
        Require.cache[uri] = json;
        return json;
    }

    function resolveAsNodeModule(id, root) {
        let base = root ? [root, 'node_modules'].join('/') : 'node_modules';
        const fileResolve = resolveAsFile(id, base)
        const dirResolve = resolveAsDirectory(id, base)

        let nmResolve = null
        try {
            nmResolve = (root ? resolveAsNodeModule(id, global.root.io.getParent(root)) : false);
        } catch (ex) {
            //console.error("ailed to resolve as module")
        }

        return  fileResolve || dirResolve || nmResolve;
    }

    function resolveAsDirectory(id, root) {
        let base = root ? [root, id].join('/') : id;
        const struri = ([base, 'package.json'].join('/'))
        const uri = global.root.io.uri(struri);

        if (global.root.io.exists(uri)) {

            const body = global.root.io.readFile(uri);

            const package_ = JSON.parse(body);

            // add alias to alias cache
            if (package_.es4xAlias) {
                console.log('Loading alias');
                for (let k in package_.es4xAlias) {

                    if (package_.es4xAlias.hasOwnProperty(k)) {

                        const urikeystr = ([base, 'node_modules', k].join('/'))
                        let key = global.root.io.uri(urikeystr);
                        if (Require.alias[key]) {
                            console.warn('Replacing alias [' + key + ']');
                        }

                        const urialiaskeystr = [base, package_.es4xAlias[k]].join('/')
                        Require.alias[key] = global.root.io.uri(urialiaskeystr);
                        console.log(key + ' => ' + Require.alias[key]);
                    }
                }
            }

            // resolve main if present
            if (package_.main) {

                return (resolveAsFile(package_.main, base) ||
                    resolveAsDirectory(package_.main, base));
            }

            // if no package.main exists, look for index.js
            return resolveAsFile('index.js', base);
        }

        return resolveAsFile('index.js', base);
    }

    function resolveAsFile(id, root, ext) {
        let uri;
        if (id.length > 0 && id[0] === '/') {

            uri = global.root.io.uri('file://' + normalizeName(id, ext)).normalize();

            if (!global.root.io.exists(uri)) {
                return resolveAsDirectory('file://' + id);
            }
        } else {
            let struri = root ? [root, normalizeName(id, ext)].join('/') : normalizeName(id, ext)
            uri = global.root.io.uri(struri);
        }

        // perform alias
        uri = Require.alias[uri] || uri;
        if (global.root.io.exists(uri) && global.root.io.isFile(uri)) {
            return uri;
        }
    }

    function normalizeName(fileName, ext) {
        let extension = ext || '.js';
        if (fileName.endsWith(extension)) {
            return fileName;
        }

        return fileName + extension;
    }

    function ModuleError(message, code, cause) {
        this.code = code || 'UNDEFINED';
        this.message = message || 'Error loading module';
        this.cause = cause;
    }

    ModuleError.prototype = new Error();
    ModuleError.prototype.constructor = ModuleError;

    return Module;
})(this);
