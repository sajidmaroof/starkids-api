"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __name = (target, value) => __defProp(target, "name", { value, configurable: true });
var __esm = (fn, res, err) => function __init() {
  if (err) throw err[0];
  try {
    return fn && (res = (0, fn[__getOwnPropNames(fn)[0]])(fn = 0)), res;
  } catch (e) {
    throw err = [e], e;
  }
};
var __commonJS = (cb, mod) => function __require() {
  try {
    return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
  } catch (e) {
    throw mod = 0, e;
  }
};
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// sk-empty:register-shims
var require_register_shims = __commonJS({
  "sk-empty:register-shims"() {
  }
});

// src/local-queue.cjs
var require_local_queue = __commonJS({
  "src/local-queue.cjs"(exports2, module2) {
    "use strict";
    function createLocalQueue({ name = "push-local", dlqName = name + "-dlq", maxRetries = 3, consumer, autoStart = true, delayScale = 1, log = /* @__PURE__ */ __name(() => {
    }, "log") } = {}) {
      let seq = 0, timer = null, busy = false;
      const pending = [], dead = [], ops = { write: 0, read: 0, delete: 0 };
      const due = /* @__PURE__ */ __name(() => pending.findIndex((m) => m.at <= Date.now()), "due");
      async function deliverOne(list, queueName) {
        const i = list === pending ? due() : list.length ? 0 : -1;
        if (i < 0) return false;
        const m = list.splice(i, 1)[0];
        ops.read++;
        let decision = null;
        const message = {
          id: String(m.id),
          body: m.body,
          attempts: m.attempts,
          timestamp: new Date(m.created),
          ack() {
            decision = { ack: true };
          },
          retry(o) {
            decision = { retry: true, delay: o && o.delaySeconds || 0 };
          }
        };
        try {
          await consumer({ queue: queueName, messages: [message] });
        } catch (e) {
          log("local queue: consumer crashed: " + (e && e.message));
          decision = { retry: true, delay: 0 };
        }
        if (decision && decision.retry) {
          if (list === pending && m.attempts <= maxRetries) pending.push({ ...m, attempts: m.attempts + 1, at: Date.now() + decision.delay * 1e3 * delayScale });
          else if (list === pending) {
            dead.push({ ...m, attempts: m.attempts });
            ops.write++;
          }
        } else ops.delete++;
        return true;
      }
      __name(deliverOne, "deliverOne");
      const q = {
        name,
        dlqName,
        pending,
        dead,
        ops,
        async send(body) {
          ops.write++;
          pending.push({ id: ++seq, body, attempts: 1, at: Date.now(), created: Date.now() });
          kick();
        },
        async sendBatch(msgs) {
          for (const m of msgs) {
            ops.write++;
            pending.push({ id: ++seq, body: m.body, attempts: 1, at: Date.now(), created: Date.now() });
          }
          kick();
        },
        /** Deliver everything that is due (and dead letters) until idle. For tests: drain(true) also waits for delayed retries. */
        async drain(waitForDelayed = false) {
          for (; ; ) {
            if (await deliverOne(pending, name)) continue;
            if (await deliverOne(dead, dlqName)) continue;
            if (waitForDelayed && pending.length) {
              await new Promise((r) => setTimeout(r, Math.max(1, Math.min(...pending.map((m) => m.at)) - Date.now())));
              continue;
            }
            return;
          }
        },
        stop() {
          if (timer) clearTimeout(timer);
          timer = null;
        }
      };
      function kick() {
        if (!autoStart || timer) return;
        timer = setTimeout(/* @__PURE__ */ __name(async function loop() {
          timer = null;
          if (busy) return;
          busy = true;
          try {
            await q.drain(false);
          } finally {
            busy = false;
          }
          if (pending.length) timer = setTimeout(loop, Math.max(5, Math.min(...pending.map((m) => m.at)) - Date.now()));
        }, "loop"), 0);
      }
      __name(kick, "kick");
      return q;
    }
    __name(createLocalQueue, "createLocalQueue");
    module2.exports = { createLocalQueue };
  }
});

// src/shims/functions-https.cjs
var require_functions_https = __commonJS({
  "src/shims/functions-https.cjs"(exports2) {
    "use strict";
    exports2.onRequest = (opts, handler) => Object.assign(handler, { __http: true, __opts: opts });
  }
});

// src/shims/functions-firestore.cjs
var require_functions_firestore = __commonJS({
  "src/shims/functions-firestore.cjs"(exports2) {
    "use strict";
    var wrap = /* @__PURE__ */ __name((path, handler) => Object.assign(handler, { run: handler, __trigger: path }), "wrap");
    exports2.onDocumentCreated = wrap;
    exports2.onDocumentWritten = wrap;
  }
});

// src/shims/functions-scheduler.cjs
var require_functions_scheduler = __commonJS({
  "src/shims/functions-scheduler.cjs"(exports2) {
    "use strict";
    exports2.onSchedule = (schedule, handler) => Object.assign(handler, { run: handler, __schedule: schedule });
  }
});

// src/shims/admin-app.cjs
var require_admin_app = __commonJS({
  "src/shims/admin-app.cjs"(exports2) {
    "use strict";
    exports2.initializeApp = (options = {}, name = "[DEFAULT]") => ({ name, options });
    exports2.getApps = () => [];
  }
});

// src/firestore-rest.cjs
var require_firestore_rest = __commonJS({
  "src/firestore-rest.cjs"(exports2, module2) {
    "use strict";
    var DELETE = /* @__PURE__ */ Symbol("FieldValue.delete");
    var FieldValue = { delete: /* @__PURE__ */ __name(() => DELETE, "delete") };
    var Timestamp = class extends Date {
      static {
        __name(this, "Timestamp");
      }
      toMillis() {
        return this.getTime();
      }
      toDate() {
        return new Date(this.getTime());
      }
    };
    var GRPC = {
      OK: 0,
      CANCELLED: 1,
      UNKNOWN: 2,
      INVALID_ARGUMENT: 3,
      DEADLINE_EXCEEDED: 4,
      NOT_FOUND: 5,
      ALREADY_EXISTS: 6,
      PERMISSION_DENIED: 7,
      RESOURCE_EXHAUSTED: 8,
      FAILED_PRECONDITION: 9,
      ABORTED: 10,
      OUT_OF_RANGE: 11,
      UNIMPLEMENTED: 12,
      INTERNAL: 13,
      UNAVAILABLE: 14,
      DATA_LOSS: 15,
      UNAUTHENTICATED: 16
    };
    var HTTP_TO_GRPC = { 400: 3, 401: 16, 403: 7, 404: 5, 409: 6, 412: 9, 429: 8, 499: 1, 500: 13, 501: 12, 503: 14, 504: 4 };
    var FirestoreError = class extends Error {
      static {
        __name(this, "FirestoreError");
      }
      constructor(message, code, httpStatus) {
        super(message);
        this.name = "FirestoreError";
        this.code = code;
        this.httpStatus = httpStatus;
      }
    };
    var isPlainObject = /* @__PURE__ */ __name((v) => v !== null && typeof v === "object" && !Array.isArray(v) && !(v instanceof Date) && (Object.getPrototypeOf(v) === Object.prototype || Object.getPrototypeOf(v) === null), "isPlainObject");
    function toValue(v, where = "value") {
      if (v === void 0) throw new FirestoreError('Cannot use "undefined" as a Firestore value (' + where + ").", GRPC.INVALID_ARGUMENT, 400);
      if (v === DELETE) throw new FirestoreError("FieldValue.delete() is only allowed at the top level of set(merge)/update (" + where + ").", GRPC.INVALID_ARGUMENT, 400);
      if (v === null) return { nullValue: null };
      switch (typeof v) {
        case "boolean":
          return { booleanValue: v };
        case "string":
          return { stringValue: v };
        case "number":
          if (Number.isInteger(v) && Math.abs(v) <= Number.MAX_SAFE_INTEGER) return { integerValue: String(v) };
          return { doubleValue: Number.isNaN(v) ? "NaN" : v === Infinity ? "Infinity" : v === -Infinity ? "-Infinity" : v };
        case "bigint":
          return { integerValue: v.toString() };
        default:
      }
      if (v instanceof Date) return { timestampValue: v.toISOString() };
      if (Array.isArray(v)) return { arrayValue: { values: v.map((x, i) => toValue(x, where + "[" + i + "]")) } };
      if (isPlainObject(v)) return { mapValue: { fields: toFields(v, where) } };
      throw new FirestoreError("Unsupported Firestore value type at " + where + ".", GRPC.INVALID_ARGUMENT, 400);
    }
    __name(toValue, "toValue");
    function toFields(obj, where = "value") {
      const fields = {};
      for (const [k, v] of Object.entries(obj)) fields[k] = toValue(v, where + "." + k);
      return fields;
    }
    __name(toFields, "toFields");
    function fromValue(v) {
      if (!v || typeof v !== "object") return null;
      if ("nullValue" in v) return null;
      if ("booleanValue" in v) return v.booleanValue;
      if ("stringValue" in v) return v.stringValue;
      if ("integerValue" in v) return Number(v.integerValue);
      if ("doubleValue" in v) return v.doubleValue === "NaN" ? NaN : v.doubleValue === "Infinity" ? Infinity : v.doubleValue === "-Infinity" ? -Infinity : Number(v.doubleValue);
      if ("timestampValue" in v) return new Timestamp(v.timestampValue);
      if ("arrayValue" in v) return (v.arrayValue.values || []).map(fromValue);
      if ("mapValue" in v) return fromFields(v.mapValue.fields || {});
      if ("referenceValue" in v) return v.referenceValue;
      throw new FirestoreError("Unsupported Firestore value in response.", GRPC.UNIMPLEMENTED, 500);
    }
    __name(fromValue, "fromValue");
    function fromFields(fields) {
      const out = {};
      for (const [k, v] of Object.entries(fields)) out[k] = fromValue(v);
      return out;
    }
    __name(fromFields, "fromFields");
    var cloneData = /* @__PURE__ */ __name((d) => {
      const c = /* @__PURE__ */ __name((v) => v instanceof Timestamp ? new Timestamp(v.getTime()) : Array.isArray(v) ? v.map(c) : isPlainObject(v) ? Object.fromEntries(Object.entries(v).map(([k, x]) => [k, c(x)])) : v, "c");
      return c(d);
    }, "cloneData");
    var segment = /* @__PURE__ */ __name((s) => /^[A-Za-z_][A-Za-z0-9_]*$/.test(s) ? s : "`" + s.replace(/\\/g, "\\\\").replace(/`/g, "\\`") + "`", "segment");
    var pathString = /* @__PURE__ */ __name((parts) => parts.map(segment).join("."), "pathString");
    function mergeParts(obj, prefix, fields, paths) {
      for (const [k, v] of Object.entries(obj)) {
        const p = [...prefix, k];
        if (v === void 0) throw new FirestoreError('Cannot use "undefined" as a Firestore value (' + pathString(p) + ").", GRPC.INVALID_ARGUMENT, 400);
        if (v === DELETE) {
          paths.push(pathString(p));
          continue;
        }
        if (isPlainObject(v) && Object.keys(v).length > 0) {
          const nested = {};
          mergeParts(v, p, nested, paths);
          fields[k] = { mapValue: { fields: nested } };
        } else {
          fields[k] = toValue(v, pathString(p));
          paths.push(pathString(p));
        }
      }
    }
    __name(mergeParts, "mergeParts");
    function updateParts(data) {
      const fields = {}, paths = [];
      for (const [key, v] of Object.entries(data)) {
        const parts = key.split(".");
        paths.push(pathString(parts));
        if (v === DELETE) continue;
        let cur = fields;
        parts.slice(0, -1).forEach((seg) => {
          cur = (cur[seg] ||= { mapValue: { fields: {} } }).mapValue.fields;
        });
        cur[parts[parts.length - 1]] = toValue(v, key);
      }
      return { fields, paths };
    }
    __name(updateParts, "updateParts");
    var AUTO = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    function autoId() {
      const b = new Uint8Array(20);
      crypto.getRandomValues(b);
      return Array.from(b, (x) => AUTO[x % AUTO.length]).join("");
    }
    __name(autoId, "autoId");
    var DocumentSnapshot = class {
      static {
        __name(this, "DocumentSnapshot");
      }
      constructor(ref, restDoc) {
        this.ref = ref;
        this.id = ref.id;
        this.exists = !!restDoc;
        this._data = restDoc ? fromFields(restDoc.fields || {}) : void 0;
        this.createTime = restDoc && restDoc.createTime ? new Timestamp(restDoc.createTime) : void 0;
        this.updateTime = restDoc && restDoc.updateTime ? new Timestamp(restDoc.updateTime) : void 0;
      }
      data() {
        return this._data === void 0 ? void 0 : cloneData(this._data);
      }
      get(field) {
        return String(field).split(".").reduce((o, k) => o == null ? void 0 : o[k], this._data);
      }
    };
    var QuerySnapshot = class {
      static {
        __name(this, "QuerySnapshot");
      }
      constructor(query, docs) {
        this.query = query;
        this.docs = docs;
        this.size = docs.length;
        this.empty = docs.length === 0;
      }
      forEach(fn) {
        this.docs.forEach(fn);
      }
    };
    var Query = class _Query {
      static {
        __name(this, "Query");
      }
      constructor(db, parentPath, collectionId, opts = {}) {
        this._db = db;
        this._parent = parentPath;
        this._collectionId = collectionId;
        this._o = { allDescendants: false, filters: [], orders: [], limit: void 0, cursor: void 0, ...opts };
      }
      _with(patch) {
        return new _Query(this._db, this._parent, this._collectionId, { ...this._o, ...patch });
      }
      where(field, op, value) {
        const ops = {
          "==": "EQUAL",
          "!=": "NOT_EQUAL",
          "<": "LESS_THAN",
          "<=": "LESS_THAN_OR_EQUAL",
          ">": "GREATER_THAN",
          ">=": "GREATER_THAN_OR_EQUAL",
          "in": "IN",
          "not-in": "NOT_IN",
          "array-contains": "ARRAY_CONTAINS",
          "array-contains-any": "ARRAY_CONTAINS_ANY"
        };
        if (!ops[op]) throw new FirestoreError("Unsupported query operator " + op, GRPC.INVALID_ARGUMENT, 400);
        return this._with({ filters: [...this._o.filters, { field, op: ops[op], value }] });
      }
      orderBy(field, direction = "asc") {
        return this._with({ orders: [...this._o.orders, { field, direction: direction === "desc" ? "DESCENDING" : "ASCENDING" }] });
      }
      limit(n) {
        return this._with({ limit: n });
      }
      startAfter(...args) {
        return this._with({ cursor: args });
      }
      async get() {
        return this._db._runQuery(this, void 0);
      }
      _structured(db) {
        const o = this._o;
        const q = { from: [{ collectionId: this._collectionId, ...o.allDescendants ? { allDescendants: true } : {} }] };
        const fv = /* @__PURE__ */ __name((f) => ({ fieldPath: f === "__name__" ? "__name__" : pathString(f.split(".")) }), "fv");
        const valueFor = /* @__PURE__ */ __name((field, v) => field === "__name__" ? { referenceValue: db._name(String(v)) } : toValue(v, field), "valueFor");
        const filters = o.filters.map((f) => ({ fieldFilter: { field: fv(f.field), op: f.op, value: valueFor(f.field, f.value) } }));
        if (filters.length === 1) q.where = filters[0];
        else if (filters.length > 1) q.where = { compositeFilter: { op: "AND", filters } };
        let orders = o.orders.slice();
        if (o.cursor) {
          if (!orders.some((x) => x.field === "__name__")) orders.push({ field: "__name__", direction: orders.length ? orders[orders.length - 1].direction : "ASCENDING" });
        }
        if (orders.length) q.orderBy = orders.map((x) => ({ field: fv(x.field), direction: x.direction }));
        if (o.cursor) {
          const first = o.cursor[0];
          let values;
          if (first instanceof DocumentSnapshot && o.cursor.length === 1) {
            values = orders.map((x) => x.field === "__name__" ? { referenceValue: db._name(first.ref.path) } : toValue(first.get(x.field), x.field));
          } else values = o.cursor.map((v, i) => valueFor(orders[i] ? orders[i].field : "__name__", v));
          q.startAt = { values, before: false };
        }
        if (o.limit !== void 0) q.limit = o.limit;
        return q;
      }
    };
    var CollectionReference = class extends Query {
      static {
        __name(this, "CollectionReference");
      }
      constructor(db, path) {
        const parts = path.split("/");
        if (parts.length % 2 === 0) throw new FirestoreError("Invalid collection path: " + path, GRPC.INVALID_ARGUMENT, 400);
        super(db, parts.slice(0, -1).join("/"), parts[parts.length - 1]);
        this.path = path;
        this.id = parts[parts.length - 1];
      }
      get parent() {
        const p = this._parent;
        return p ? new DocumentReference(this._db, p) : null;
      }
      doc(id) {
        return new DocumentReference(this._db, this.path + "/" + (id || autoId()));
      }
    };
    var DocumentReference = class {
      static {
        __name(this, "DocumentReference");
      }
      constructor(db, path) {
        const parts = path.split("/");
        if (parts.length % 2 === 1) throw new FirestoreError("Invalid document path: " + path, GRPC.INVALID_ARGUMENT, 400);
        this._db = db;
        this.path = path;
        this.id = parts[parts.length - 1];
      }
      get parent() {
        return new CollectionReference(this._db, this.path.split("/").slice(0, -1).join("/"));
      }
      collection(name) {
        return new CollectionReference(this._db, this.path + "/" + name);
      }
      get() {
        return this._db._getDoc(this, void 0);
      }
      // async: validation errors surface as rejected promises
      async set(data, opts) {
        await this._db._commit([this._db._write("set", this, data, opts)]);
      }
      async update(data) {
        await this._db._commit([this._db._write("update", this, data)]);
      }
      async create(data) {
        await this._db._commit([this._db._write("create", this, data)]);
      }
      async delete() {
        await this._db._commit([this._db._write("delete", this)]);
      }
    };
    var WriteBatch = class {
      static {
        __name(this, "WriteBatch");
      }
      constructor(db) {
        this._db = db;
        this._writes = [];
      }
      set(ref, data, opts) {
        this._writes.push(this._db._write("set", ref, data, opts));
        return this;
      }
      update(ref, data) {
        this._writes.push(this._db._write("update", ref, data));
        return this;
      }
      create(ref, data) {
        this._writes.push(this._db._write("create", ref, data));
        return this;
      }
      delete(ref) {
        this._writes.push(this._db._write("delete", ref));
        return this;
      }
      async commit() {
        if (this._writes.length > 500) throw new FirestoreError("A batch may contain at most 500 writes.", GRPC.INVALID_ARGUMENT, 400);
        if (this._writes.length) await this._db._commit(this._writes);
      }
    };
    var txReadErrors = /* @__PURE__ */ new WeakSet();
    var Transaction = class {
      static {
        __name(this, "Transaction");
      }
      constructor(db, retryOf) {
        this._db = db;
        this._retryOf = retryOf;
        this._writes = [];
        this._id = null;
        this._starting = null;
        this._tick = null;
      }
      async get(refOrQuery) {
        try {
          return await new Promise((resolve, reject) => {
            if (!this._tick) {
              const tick = this._tick = { docs: [], queries: [] };
              queueMicrotask(() => {
                this._tick = null;
                this._flush(tick);
              });
            }
            this._tick[refOrQuery instanceof DocumentReference ? "docs" : "queries"].push({ target: refOrQuery, resolve, reject });
          });
        } catch (e) {
          if (e instanceof FirestoreError) txReadErrors.add(e);
          throw e;
        }
      }
      _txField() {
        return this._id ? { transaction: this._id } : { newTransaction: { readWrite: this._retryOf ? { retryTransaction: this._retryOf } : {} } };
      }
      async _flush({ docs, queries }) {
        const settle = /* @__PURE__ */ __name((items, promise) => promise.then((rs) => items.forEach((it, i) => it.resolve(rs[i])), (e) => items.forEach((it) => it.reject(e))), "settle");
        const pending = [...docs, ...queries];
        try {
          if (!this._id && !this._starting) {
            const starter = docs.length ? docs : [queries[0]];
            const run = docs.length ? this._db._batchGetTx(docs.map((d) => d.target), this._txField()) : this._db._runQueryTx(queries[0].target, this._txField()).then((r) => ({ transaction: r.transaction, snaps: [r.snap] }));
            this._starting = run.then((r) => {
              if (!r.transaction) throw new FirestoreError("Firestore did not start the transaction.", GRPC.INTERNAL, 500);
              return this._id = r.transaction;
            });
            this._starting.catch(() => {
            });
            await settle(starter, this._starting.then(() => run.then((r) => r.snaps)));
            if (!this._id) throw await this._starting.then(() => null, (e) => e);
            if (docs.length) docs = [];
            else queries = queries.slice(1);
          } else if (!this._id) await this._starting;
          const work = [];
          if (docs.length) work.push(settle(docs, this._db._batchGetTx(docs.map((d) => d.target), { transaction: this._id }).then((r) => r.snaps)));
          for (const q of queries) work.push(settle([q], this._db._runQueryTx(q.target, { transaction: this._id }).then((r) => [r.snap])));
          await Promise.all(work);
        } catch (e) {
          for (const it of pending) it.reject(e);
        }
      }
      set(ref, data, opts) {
        this._writes.push(this._db._write("set", ref, data, opts));
        return this;
      }
      update(ref, data) {
        this._writes.push(this._db._write("update", ref, data));
        return this;
      }
      create(ref, data) {
        this._writes.push(this._db._write("create", ref, data));
        return this;
      }
      delete(ref) {
        this._writes.push(this._db._write("delete", ref));
        return this;
      }
    };
    var Firestore = class {
      static {
        __name(this, "Firestore");
      }
      /** getConfig() -> {projectId, baseUrl, getToken(scopes), fetch?, maxAttempts?, retryBaseMs?} (evaluated lazily, per call). */
      constructor(getConfig) {
        this._getConfig = getConfig;
        this.commitObservers = [];
      }
      _cfg() {
        return this._getConfig();
      }
      _root() {
        const c = this._cfg();
        return c.baseUrl + "/projects/" + c.projectId + "/databases/(default)/documents";
      }
      _name(path) {
        return "projects/" + this._cfg().projectId + "/databases/(default)/documents/" + path;
      }
      doc(path) {
        return new DocumentReference(this, path);
      }
      collection(path) {
        return new CollectionReference(this, path);
      }
      collectionGroup(id) {
        return new Query(this, "", id, { allDescendants: true });
      }
      batch() {
        return new WriteBatch(this);
      }
      async terminate() {
      }
      async _http(method, url, body, { retry = false } = {}) {
        const c = this._cfg();
        const f = c.fetch || globalThis.fetch;
        const attempts = retry ? 3 : 1;
        let last;
        for (let i = 0; i < attempts; i++) {
          const token = await c.getToken(["https://www.googleapis.com/auth/datastore"]);
          let res;
          try {
            res = await f(url, { method, headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" }, body: body === void 0 ? void 0 : JSON.stringify(body) });
          } catch (e) {
            last = new FirestoreError("Network error contacting Firestore.", GRPC.UNAVAILABLE, 0);
            await sleep(50 * (i + 1));
            continue;
          }
          let json2;
          const text = await res.text();
          try {
            json2 = text ? JSON.parse(text) : {};
          } catch (_) {
            json2 = {};
          }
          if (res.ok) return json2;
          const status = json2 && json2.error && json2.error.status;
          const code = status && GRPC[status] !== void 0 ? GRPC[status] : HTTP_TO_GRPC[res.status] ?? GRPC.UNKNOWN;
          last = new FirestoreError(json2.error && json2.error.message || "Firestore HTTP " + res.status, code, res.status);
          if (retry && (code === GRPC.UNAVAILABLE || code === GRPC.RESOURCE_EXHAUSTED) && i < attempts - 1) {
            await sleep(100 * (i + 1) ** 2);
            continue;
          }
          throw last;
        }
        throw last;
      }
      // batchGet (not GET document): it works with transactions on both Firestore and its emulator.
      async _getDoc(ref, txId) {
        return (await this._batchGetTx([ref], txId ? { transaction: txId } : {})).snaps[0];
      }
      // One batchGet for several documents. Results come back in any order and are matched by name; a missing document
      // is a snapshot with exists === false. `txField` is {}, {transaction} or {newTransaction} (returns the new id).
      // Only plain reads are retried at the HTTP level: a transactional read is retried by runTransaction, never here.
      async _batchGetTx(refs, txField) {
        const names = refs.map((r) => this._name(r.path));
        const out = await this._http("POST", this._root() + ":batchGet", { documents: [...new Set(names)], ...txField }, { retry: !txField.transaction && !txField.newTransaction });
        const items = Array.isArray(out) ? out : [];
        const byName = /* @__PURE__ */ new Map();
        for (const x of items) if (x.found) byName.set(x.found.name, x.found);
        return { transaction: (items.find((x) => x.transaction) || {}).transaction, snaps: refs.map((r, i) => new DocumentSnapshot(r, byName.get(names[i]) || null)) };
      }
      /** Admin SDK getAll(...refs[, readOptions]): ONE batchGet; snapshots in argument order (a missing document has
       *  exists === false). A trailing read-options object is accepted for compatibility; full documents are returned. */
      async getAll(...args) {
        const last = args[args.length - 1];
        const refs = last && typeof last === "object" && !(last instanceof DocumentReference) ? args.slice(0, -1) : args;
        if (!refs.length || !refs.every((r) => r instanceof DocumentReference)) throw new FirestoreError("getAll() requires one or more document references.", GRPC.INVALID_ARGUMENT, 400);
        return (await this._batchGetTx(refs, {})).snaps;
      }
      async _runQuery(query, txId) {
        return (await this._runQueryTx(query, txId ? { transaction: txId } : {})).snap;
      }
      async _runQueryTx(query, txField) {
        const parent = query._parent ? "/" + encodePath(query._parent) : "";
        const body = { structuredQuery: query._structured(this), ...txField };
        const out = await this._http("POST", this._root() + parent + ":runQuery", body, { retry: !txField.transaction && !txField.newTransaction });
        const docs = [];
        let transaction;
        for (const item of Array.isArray(out) ? out : []) {
          if (item.transaction) transaction = item.transaction;
          if (!item.document) continue;
          const path = item.document.name.split("/documents/")[1];
          docs.push(new DocumentSnapshot(new DocumentReference(this, path), item.document));
        }
        return { transaction, snap: new QuerySnapshot(query, docs) };
      }
      _write(kind, ref, data, opts) {
        const name = this._name(ref.path);
        if (kind === "delete") return { delete: name };
        if (data === null || typeof data !== "object" || Array.isArray(data)) throw new FirestoreError("Data must be an object.", GRPC.INVALID_ARGUMENT, 400);
        if (kind === "create") return { update: { name, fields: toFields(data) }, currentDocument: { exists: false } };
        if (kind === "update") {
          const { fields, paths } = updateParts(data);
          return { update: { name, fields }, updateMask: { fieldPaths: paths }, currentDocument: { exists: true } };
        }
        if (opts && opts.merge) {
          const fields = {}, paths = [];
          mergeParts(data, [], fields, paths);
          return { update: { name, fields }, updateMask: { fieldPaths: paths } };
        }
        return { update: { name, fields: toFields(data) } };
      }
      // Observers run ONLY after Firestore confirmed the commit (never for failed/aborted attempts), so
      // callers can react to committed writes (e.g. send a push) without risking a rolled-back effect.
      async _commit(writes, txId) {
        const out = await this._http("POST", this._root() + ":commit", { writes, ...txId ? { transaction: txId } : {} });
        for (const o of this.commitObservers) {
          try {
            o(writes);
          } catch (_) {
          }
        }
        return out;
      }
      async runTransaction(fn, { maxAttempts } = {}) {
        const max = maxAttempts || this._cfg().maxAttempts || 5;
        let lastErr, previous;
        for (let attempt = 1; attempt <= max; attempt++) {
          const tx = new Transaction(this, previous);
          let committed = false;
          try {
            const result = await fn(tx);
            if (tx._starting) await tx._starting;
            if (tx._id) await this._commit(tx._writes, tx._id);
            else if (tx._writes.length) await this._commit(tx._writes);
            committed = true;
            return result;
          } catch (e) {
            const id = tx._id || (tx._starting ? await tx._starting.catch(() => null) : null);
            if (!committed && id) await this._http("POST", this._root() + ":rollback", { transaction: id }).catch(() => {
            });
            if (retryableTxError(e) && attempt < max) {
              lastErr = e;
              previous = id || void 0;
              await sleep(txBackoffMs(attempt, this._cfg().retryBaseMs ?? 1e3));
              continue;
            }
            throw e;
          }
        }
        throw lastErr;
      }
    };
    var sleep = /* @__PURE__ */ __name((ms) => new Promise((r) => setTimeout(r, ms)), "sleep");
    var TRANSIENT_READ = /* @__PURE__ */ new Set([GRPC.CANCELLED, GRPC.UNKNOWN, GRPC.DEADLINE_EXCEEDED, GRPC.INTERNAL, GRPC.UNAVAILABLE, GRPC.RESOURCE_EXHAUSTED]);
    var retryableTxError = /* @__PURE__ */ __name((e) => e instanceof FirestoreError && (e.code === GRPC.ABORTED || TRANSIENT_READ.has(e.code) && txReadErrors.has(e)), "retryableTxError");
    var txBackoffMs = /* @__PURE__ */ __name((attempt, base) => Math.min(base * 1.5 ** (attempt - 1), 6e4) * (0.5 + Math.random()), "txBackoffMs");
    var encodePath = /* @__PURE__ */ __name((p) => p.split("/").map(encodeURIComponent).join("/"), "encodePath");
    function createFirestore(config) {
      return new Firestore(typeof config === "function" ? config : () => config);
    }
    __name(createFirestore, "createFirestore");
    module2.exports = {
      createFirestore,
      Firestore,
      FieldValue,
      Timestamp,
      FirestoreError,
      GRPC,
      toValue,
      fromValue,
      fromFields,
      DocumentReference,
      CollectionReference,
      DocumentSnapshot,
      QuerySnapshot,
      Query,
      Transaction,
      WriteBatch
    };
  }
});

// src/auth.cjs
var require_auth = __commonJS({
  "src/auth.cjs"(exports2, module2) {
    "use strict";
    var JWKS_URL = "https://www.googleapis.com/service_accounts/v1/jwk/securetoken@system.gserviceaccount.com";
    var GENERIC = "Please sign in again.";
    var B64URL = /^[A-Za-z0-9_-]+$/;
    var AuthError = class extends Error {
      static {
        __name(this, "AuthError");
      }
      constructor(code, reason) {
        super(GENERIC);
        this.name = "AuthError";
        this.code = code;
        this.status = 401;
        this.reason = reason;
      }
    };
    var b64urlToBytes = /* @__PURE__ */ __name((s) => {
      if (!B64URL.test(s)) throw new AuthError("auth/argument-error", "segment is not base64url");
      const pad = "=".repeat((4 - s.length % 4) % 4);
      const bin = atob(s.replace(/-/g, "+").replace(/_/g, "/") + pad);
      return Uint8Array.from(bin, (c) => c.charCodeAt(0));
    }, "b64urlToBytes");
    var decodeJson = /* @__PURE__ */ __name((s) => {
      try {
        return JSON.parse(new TextDecoder().decode(b64urlToBytes(s)));
      } catch (e) {
        if (e instanceof AuthError) throw e;
        throw new AuthError("auth/argument-error", "segment is not JSON");
      }
    }, "decodeJson");
    function createVerifier(cfg) {
      if (!cfg || !cfg.projectId) throw new Error("projectId is required");
      const f = cfg.fetch || ((...a) => globalThis.fetch(...a));
      const now = cfg.now || Date.now;
      const leeway = cfg.leewaySeconds ?? 5;
      const ttl = cfg.revocationTtlMs ?? 6e4;
      const issuer = "https://securetoken.google.com/" + cfg.projectId;
      let keys = null, keysAt = 0, keysExpire = 0, lastForced = 0;
      const cryptoKeys = /* @__PURE__ */ new Map();
      const userCache = /* @__PURE__ */ new Map();
      async function loadKeys(force) {
        const t = now();
        if (!force && keys && t < keysExpire) return keys;
        if (force && t - lastForced < 6e4 && keys) return keys;
        if (force) lastForced = t;
        const res = await f(cfg.jwksUrl || JWKS_URL);
        if (!res.ok) {
          if (keys) return keys;
          throw new AuthError("auth/internal-error", "jwks fetch failed");
        }
        const body = await res.json();
        const maxAge = /max-age=(\d+)/.exec(res.headers.get("cache-control") || "");
        const next = {};
        for (const k of body.keys || []) if (k.kid && k.kty === "RSA") next[k.kid] = k;
        keys = next;
        keysAt = t;
        keysExpire = t + (maxAge ? Number(maxAge[1]) * 1e3 : 36e5);
        cryptoKeys.clear();
        return keys;
      }
      __name(loadKeys, "loadKeys");
      async function keyFor(kid) {
        let all = await loadKeys(false);
        if (!all[kid]) all = await loadKeys(true);
        const jwk = all[kid];
        if (!jwk) throw new AuthError("auth/argument-error", "unknown kid");
        if (!cryptoKeys.has(kid)) {
          cryptoKeys.set(kid, await crypto.subtle.importKey(
            "jwk",
            { kty: "RSA", n: jwk.n, e: jwk.e, alg: "RS256", ext: true },
            { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
            false,
            ["verify"]
          ));
        }
        return cryptoKeys.get(kid);
      }
      __name(keyFor, "keyFor");
      async function verifyIdToken(token, checkRevoked = false) {
        if (typeof token !== "string" || token.length === 0 || token.length > 8192) throw new AuthError("auth/argument-error", "token missing or too long");
        const parts = token.split(".");
        if (parts.length !== 3) throw new AuthError("auth/argument-error", "not a JWT");
        const header = decodeJson(parts[0]);
        const claims = decodeJson(parts[1]);
        if (!header || typeof header !== "object" || !claims || typeof claims !== "object") throw new AuthError("auth/argument-error", "bad JSON");
        if (header.alg === "none" && cfg.emulator === true) {
          if (parts[2] !== "") throw new AuthError("auth/argument-error", "emulator token must be unsigned");
        } else {
          if (header.alg !== "RS256") throw new AuthError("auth/argument-error", "unsupported alg " + String(header.alg));
          if (typeof header.kid !== "string" || !header.kid) throw new AuthError("auth/argument-error", "missing kid");
          const key = await keyFor(header.kid);
          const sig = b64urlToBytes(parts[2]);
          const ok = await crypto.subtle.verify("RSASSA-PKCS1-v1_5", key, sig, new TextEncoder().encode(parts[0] + "." + parts[1]));
          if (!ok) throw new AuthError("auth/argument-error", "bad signature");
        }
        const nowSec = Math.floor(now() / 1e3);
        if (claims.iss !== issuer) throw new AuthError("auth/argument-error", "wrong issuer");
        if (claims.aud !== cfg.projectId) throw new AuthError("auth/argument-error", "wrong audience");
        if (typeof claims.exp !== "number" || claims.exp + leeway < nowSec) throw new AuthError("auth/id-token-expired", "expired");
        if (typeof claims.iat !== "number" || claims.iat - leeway > nowSec) throw new AuthError("auth/argument-error", "iat in the future");
        if (typeof claims.auth_time !== "number" || claims.auth_time - leeway > nowSec) throw new AuthError("auth/argument-error", "auth_time in the future");
        if (typeof claims.sub !== "string" || !claims.sub || claims.sub.length > 128) throw new AuthError("auth/argument-error", "bad sub");
        const decoded = { ...claims, uid: claims.sub };
        if (checkRevoked) {
          if (typeof cfg.lookupUser !== "function") throw new AuthError("auth/internal-error", "revocation lookup not configured");
          const user = await cachedUser(claims.sub);
          if (!user) throw new AuthError("auth/user-not-found", "user does not exist");
          if (user.disabled) throw new AuthError("auth/user-disabled", "user disabled");
          const validSince = Number(user.validSince || 0);
          if (validSince && claims.auth_time < validSince) throw new AuthError("auth/id-token-revoked", "issued before validSince");
        }
        return decoded;
      }
      __name(verifyIdToken, "verifyIdToken");
      async function cachedUser(uid) {
        const hit = userCache.get(uid), t = now();
        if (hit && t - hit.at < ttl) return hit.user;
        const user = await cfg.lookupUser(uid);
        userCache.set(uid, { at: t, user });
        if (userCache.size > 5e3) userCache.delete(userCache.keys().next().value);
        return user;
      }
      __name(cachedUser, "cachedUser");
      return { verifyIdToken, _clearUserCache: /* @__PURE__ */ __name(() => userCache.clear(), "_clearUserCache") };
    }
    __name(createVerifier, "createVerifier");
    module2.exports = { createVerifier, AuthError, JWKS_URL };
  }
});

// src/google-auth.cjs
var require_google_auth = __commonJS({
  "src/google-auth.cjs"(exports2, module2) {
    "use strict";
    var b64url = /* @__PURE__ */ __name((bytes) => btoa(String.fromCharCode(...new Uint8Array(bytes))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, ""), "b64url");
    var strB64url = /* @__PURE__ */ __name((s) => b64url(new TextEncoder().encode(s)), "strB64url");
    var pemToDer = /* @__PURE__ */ __name((pem) => {
      const body = pem.replace(/-----BEGIN [A-Z ]+-----/, "").replace(/-----END [A-Z ]+-----/, "").replace(/\s+/g, "");
      return Uint8Array.from(atob(body), (c) => c.charCodeAt(0));
    }, "pemToDer");
    function createTokenProvider(cfg) {
      const f = cfg.fetch || ((...a) => globalThis.fetch(...a));
      const now = cfg.now || Date.now;
      let sa = null, key = null;
      const cache = /* @__PURE__ */ new Map();
      const inflight = /* @__PURE__ */ new Map();
      function account() {
        if (sa) return sa;
        const raw = cfg.serviceAccountJson;
        if (!raw) throw new Error("Service account is not configured.");
        try {
          sa = typeof raw === "string" ? JSON.parse(raw.trim()) : raw;
        } catch (_) {
          throw new Error("Service account JSON could not be parsed.");
        }
        if (!sa.client_email || !sa.private_key) throw new Error("Service account JSON is incomplete.");
        return sa;
      }
      __name(account, "account");
      async function signKey() {
        if (!key) key = await crypto.subtle.importKey(
          "pkcs8",
          pemToDer(account().private_key),
          { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
          false,
          ["sign"]
        );
        return key;
      }
      __name(signKey, "signKey");
      async function mint(scopes) {
        const a = account();
        const iat = Math.floor(now() / 1e3);
        const header = strB64url(JSON.stringify({ alg: "RS256", typ: "JWT" }));
        const claim = strB64url(JSON.stringify({
          iss: a.client_email,
          scope: scopes.join(" "),
          aud: a.token_uri || "https://oauth2.googleapis.com/token",
          iat,
          exp: iat + 3600
        }));
        const sig = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", await signKey(), new TextEncoder().encode(header + "." + claim));
        const res = await f(a.token_uri || "https://oauth2.googleapis.com/token", {
          method: "POST",
          headers: { "Content-Type": "application/x-www-form-urlencoded" },
          body: "grant_type=" + encodeURIComponent("urn:ietf:params:oauth:grant-type:jwt-bearer") + "&assertion=" + header + "." + claim + "." + b64url(sig)
        });
        if (!res.ok) throw new Error("Google token exchange failed (HTTP " + res.status + ").");
        const body = await res.json();
        return { token: body.access_token, exp: now() + (Number(body.expires_in) || 3600) * 1e3 };
      }
      __name(mint, "mint");
      async function getToken(scopes) {
        if (cfg.emulator) return "owner";
        const k = [...scopes].sort().join(" ");
        const hit = cache.get(k);
        if (hit && hit.exp - now() > 12e4) return hit.token;
        if (!inflight.has(k)) inflight.set(k, mint(scopes).then((t) => {
          cache.set(k, t);
          return t;
        }).finally(() => inflight.delete(k)));
        return (await inflight.get(k)).token;
      }
      __name(getToken, "getToken");
      return { getToken };
    }
    __name(createTokenProvider, "createTokenProvider");
    module2.exports = { createTokenProvider };
  }
});

// src/runtime.cjs
var require_runtime = __commonJS({
  "src/runtime.cjs"(exports2, module2) {
    "use strict";
    var { AsyncLocalStorage } = require("node:async_hooks");
    var { createFirestore, FieldValue, Timestamp, fromFields } = require_firestore_rest();
    var { createVerifier } = require_auth();
    var { createTokenProvider } = require_google_auth();
    var overrides = {};
    var cache = {};
    var env2 = /* @__PURE__ */ __name((n) => globalThis.process && globalThis.process.env ? globalThis.process.env[n] : void 0, "env");
    var als = new AsyncLocalStorage();
    var SUBREQUEST_LIMIT = 40;
    var newContext = /* @__PURE__ */ __name(() => ({ subrequests: 0, notes: [], calls: {}, sim: {} }), "newContext");
    var withContext = /* @__PURE__ */ __name((store, fn) => als.run(store, fn), "withContext");
    var currentContext = /* @__PURE__ */ __name(() => als.getStore(), "currentContext");
    var remaining = /* @__PURE__ */ __name(() => {
      const s = als.getStore();
      return s ? SUBREQUEST_LIMIT - s.subrequests : SUBREQUEST_LIMIT;
    }, "remaining");
    function callKind(input) {
      const u = typeof input === "string" ? input : input && input.url || "";
      if (/:(batchGet|runQuery|beginTransaction|commit|rollback)(\?|$)/.test(u)) return "firestore." + /:(\w+)(\?|$)/.exec(u)[1];
      if (/\/databases\/\(default\)\//.test(u)) return "firestore.other";
      if (u.includes("oauth2.googleapis.com")) return "oauth";
      if (u.includes("identitytoolkit")) return "auth";
      if (u.includes("fcm.googleapis.com")) return "fcm";
      return "other";
    }
    __name(callKind, "callKind");
    var fetchImpl = /* @__PURE__ */ __name(() => {
      const base = overrides.fetch || ((...a) => globalThis.fetch(...a));
      return (...a) => {
        const s = als.getStore();
        if (s) {
          s.subrequests++;
          const k = callKind(a[0]);
          const c = s.calls ||= {};
          c[k] = (c[k] || 0) + 1;
        }
        return base(...a);
      };
    }, "fetchImpl");
    var NOTIFICATION_PATH = /\/documents\/parents\/([^/]+)\/notifications\/([^/]+)$/;
    function collectNotifications(writes) {
      const s = als.getStore();
      if (!s) return;
      for (const w of writes) {
        const m = w.update && NOTIFICATION_PATH.exec(w.update.name);
        if (m && w.update.fields && w.update.fields.audience) s.notes.push({ uid: m[1], id: m[2], data: fromFields(w.update.fields) });
      }
    }
    __name(collectNotifications, "collectNotifications");
    var PROJECT_ID = /^[a-z][a-z0-9-]{4,28}[a-z0-9]$/;
    var validProject = /* @__PURE__ */ __name((id) => {
      if (typeof id !== "string" || !PROJECT_ID.test(id)) throw Object.assign(new Error("FIREBASE_PROJECT_ID is missing or invalid."), { code: "config/project-id", status: 503 });
      return id;
    }, "validProject");
    var projectId = /* @__PURE__ */ __name(() => validProject(overrides.projectId || env2("FIREBASE_PROJECT_ID") || env2("GCLOUD_PROJECT")), "projectId");
    var firestoreEmulator = /* @__PURE__ */ __name(() => env2("FIRESTORE_EMULATOR_HOST"), "firestoreEmulator");
    var authEmulator = /* @__PURE__ */ __name(() => env2("FIREBASE_AUTH_EMULATOR_HOST"), "authEmulator");
    function tokenProvider() {
      if (overrides.tokenProvider) return overrides.tokenProvider;
      const emulator = !!(firestoreEmulator() || authEmulator());
      const key = "tp:" + emulator + ":" + (env2("SERVICE_ACCOUNT_JSON") ? "sa" : "none");
      if (!cache[key]) cache[key] = createTokenProvider({ emulator, serviceAccountJson: env2("SERVICE_ACCOUNT_JSON"), fetch: fetchImpl() });
      return cache[key];
    }
    __name(tokenProvider, "tokenProvider");
    var CLOUD_PLATFORM = "https://www.googleapis.com/auth/cloud-platform";
    var SHARED_SCOPES = /* @__PURE__ */ new Set([
      CLOUD_PLATFORM,
      "https://www.googleapis.com/auth/datastore",
      "https://www.googleapis.com/auth/firebase.messaging",
      "https://www.googleapis.com/auth/identitytoolkit"
    ]);
    var googleToken = /* @__PURE__ */ __name((scopes) => tokenProvider().getToken(scopes.length && scopes.every((s) => SHARED_SCOPES.has(s)) ? [CLOUD_PLATFORM] : scopes), "googleToken");
    function firestore(forProject) {
      if (overrides.firestore) return overrides.firestore;
      const key = "db:" + (forProject || "");
      if (!cache[key]) {
        cache[key] = createFirestore(() => {
          const host = firestoreEmulator();
          return {
            projectId: forProject ? validProject(forProject) : projectId(),
            baseUrl: host ? "http://" + host + "/v1" : "https://firestore.googleapis.com/v1",
            getToken: /* @__PURE__ */ __name((s) => googleToken(s), "getToken"),
            fetch: fetchImpl()
          };
        });
        cache[key].commitObservers.push(collectNotifications);
      }
      return cache[key];
    }
    __name(firestore, "firestore");
    async function lookupUser(uid) {
      const host = authEmulator();
      const url = host ? "http://" + host + "/identitytoolkit.googleapis.com/v1/projects/" + projectId() + "/accounts:lookup" : "https://identitytoolkit.googleapis.com/v1/projects/" + projectId() + "/accounts:lookup";
      const token = await googleToken([CLOUD_PLATFORM]);
      const res = await fetchImpl()(url, {
        method: "POST",
        headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
        body: JSON.stringify({ localId: [uid] })
      });
      if (!res.ok) throw Object.assign(new Error("Identity lookup failed (HTTP " + res.status + ")."), { code: "auth/internal-error" });
      const body = await res.json();
      const u = body.users && body.users[0];
      return u ? { disabled: !!u.disabled, validSince: Number(u.validSince || 0) } : null;
    }
    __name(lookupUser, "lookupUser");
    function verifier() {
      if (overrides.verifier) return overrides.verifier;
      const emulator = !!authEmulator();
      const key = "vf:" + projectId() + ":" + emulator;
      if (!cache[key]) cache[key] = createVerifier({ projectId: projectId(), emulator, fetch: fetchImpl(), lookupUser, now: overrides.now });
      return cache[key];
    }
    __name(verifier, "verifier");
    var FCM_ERRORS = { UNREGISTERED: "messaging/registration-token-not-registered", INVALID_ARGUMENT: "messaging/invalid-registration-token", NOT_FOUND: "messaging/registration-token-not-registered" };
    var MAX_FCM_TOKENS = 25;
    var LOCAL_FCM = /^http:\/\/127\.0\.0\.1:\d{2,5}$/;
    var fcmBody = /* @__PURE__ */ __name((token, msg) => JSON.stringify({ message: {
      token,
      notification: msg.notification,
      android: msg.android && msg.android.notification ? { notification: { channel_id: msg.android.notification.channelId } } : void 0
    } }), "fcmBody");
    async function fcmResult(res) {
      if (res.ok) return { success: true };
      let status = "UNKNOWN";
      try {
        status = (await res.json()).error.status;
      } catch (_) {
      }
      return { success: false, error: { code: FCM_ERRORS[status] || "messaging/internal-error" } };
    }
    __name(fcmResult, "fcmResult");
    var SIM_PROJECT = "starkids-test";
    var SIM_ENVIRONMENT = "starkids-api-test";
    function simulationEligible() {
      try {
        return env2("FIREBASE_PROJECT_ID") === SIM_PROJECT && projectId() === SIM_PROJECT && env2("PUSH_FCM_SIMULATION") === "true" && env2("TEST_ENVIRONMENT") === SIM_ENVIRONMENT;
      } catch (_) {
        return false;
      }
    }
    __name(simulationEligible, "simulationEligible");
    var simIgnoredLogged = false;
    function warnSimulationIgnored() {
      if (simIgnoredLogged || env2("PUSH_FCM_SIMULATION") !== "true") return;
      simIgnoredLogged = true;
      console.error("FCM simulation flag ignored: this is not the approved test environment (real FCM transport in use)");
    }
    __name(warnSimulationIgnored, "warnSimulationIgnored");
    var SIM_TOKEN = /^SIM-(OK|PERM|DEAD|TEMP([1-3]))(?:-|$)/;
    function simulatedSend(token, attemptInfo) {
      const store = als.getStore();
      const bump = /* @__PURE__ */ __name((k) => {
        if (store) {
          const s = store.sim ||= {};
          s[k] = (s[k] || 0) + 1;
        }
      }, "bump");
      if (typeof token !== "string" || !token.startsWith("SIM-")) {
        bump("blocked");
        return { success: false, error: { code: "messaging/simulation-blocked" } };
      }
      const m = SIM_TOKEN.exec(token);
      if (!m) {
        bump("permanent");
        return { success: false, error: { code: "messaging/invalid-registration-token" } };
      }
      const attempt = attemptInfo && attemptInfo.attempt || 1;
      if (m[1] === "PERM") {
        bump("permanent");
        return { success: false, error: { code: "messaging/registration-token-not-registered" } };
      }
      if (m[1] === "DEAD" || m[2] && attempt <= Number(m[2])) {
        bump("transient");
        return { success: false, error: { code: "messaging/internal-error" } };
      }
      bump("ok");
      return { success: true };
    }
    __name(simulatedSend, "simulatedSend");
    var SAFE_LABEL = /^[A-Za-z0-9:()._ -]{0,40}$/;
    function logDiagnostics(store, extra = {}) {
      if (!store || !simulationEligible()) return;
      const out = {};
      for (const k of ["kind", "status", "outcome", "attempt", "queueDelayMs"]) {
        const v = extra[k];
        if (typeof v === "number" && Number.isFinite(v) || typeof v === "string" && SAFE_LABEL.test(v)) out[k] = v;
      }
      const calls = store.calls || {};
      out.firestore = Object.entries(calls).filter(([k]) => k.startsWith("firestore.")).reduce((a, [, n]) => a + n, 0);
      out.total = Object.values(calls).reduce((a, n) => a + n, 0);
      out.calls = calls;
      out.sim = store.sim || {};
      console.log("diag " + JSON.stringify(out));
    }
    __name(logDiagnostics, "logDiagnostics");
    var isSyntheticToken = /* @__PURE__ */ __name((t) => typeof t === "string" && /^sim-/i.test(t), "isSyntheticToken");
    var syntheticWarned = false;
    function rejectSynthetic() {
      const store = als.getStore();
      if (store) {
        const s = store.sim ||= {};
        s.rejected = (s.rejected || 0) + 1;
      }
      if (!syntheticWarned) {
        syntheticWarned = true;
        console.error("synthetic (SIM-) device token rejected: simulation is not active here; no FCM request was made");
      }
      return { success: false, error: { code: "messaging/synthetic-token-rejected" } };
    }
    __name(rejectSynthetic, "rejectSynthetic");
    var failClosed = /* @__PURE__ */ __name((send) => async (token, info) => isSyntheticToken(token) ? rejectSynthetic() : send(token, info), "failClosed");
    function fcmTransport(msg) {
      if (overrides.sendFcm) return (token) => overrides.sendFcm(token, msg);
      if (simulationEligible()) return async (token, attemptInfo) => simulatedSend(token, attemptInfo);
      warnSimulationIgnored();
      if (firestoreEmulator() || authEmulator()) {
        const local = env2("FCM_EMULATOR_URL");
        if (!local || !LOCAL_FCM.test(local)) return null;
        return failClosed(async (token) => fcmResult(await fetchImpl()(
          local + "/v1/projects/" + projectId() + "/messages:send",
          { method: "POST", headers: { "Content-Type": "application/json" }, body: fcmBody(token, msg) }
        )));
      }
      return failClosed(async (token) => {
        if (isSyntheticToken(token)) return rejectSynthetic();
        const bearer = await googleToken(["https://www.googleapis.com/auth/firebase.messaging"]);
        return fcmResult(await fetchImpl()("https://fcm.googleapis.com/v1/projects/" + projectId() + "/messages:send", {
          method: "POST",
          headers: { Authorization: "Bearer " + bearer, "Content-Type": "application/json" },
          body: fcmBody(token, msg)
        }));
      });
    }
    __name(fcmTransport, "fcmTransport");
    async function sendEachForMulticast(msg) {
      const tokens = msg.tokens || [];
      const send = fcmTransport(msg);
      if (!send) return { responses: tokens.map(() => ({ success: false, error: { code: "messaging/emulator-disabled" } })) };
      const store = als.getStore(), session = store && store.pushSession;
      const responses = [];
      for (const [i, token] of tokens.entries()) {
        if (session) responses.push(await session.send(token, () => send(token, { attempt: session.attempt })));
        else responses.push(i >= MAX_FCM_TOKENS ? { success: false, error: { code: "messaging/too-many-recipients" } } : await send(token, { attempt: 1 }));
      }
      return { responses };
    }
    __name(sendEachForMulticast, "sendEachForMulticast");
    async function googleGet(url, scopes) {
      const token = await googleToken(scopes);
      const res = await fetchImpl()(url, { headers: { Authorization: "Bearer " + token } });
      if (!res.ok) throw Object.assign(new Error("Google API request failed (HTTP " + res.status + ")."), { code: res.status });
      return { data: await res.json() };
    }
    __name(googleGet, "googleGet");
    module2.exports = {
      newContext,
      withContext,
      currentContext,
      remaining,
      SUBREQUEST_LIMIT,
      configure: /* @__PURE__ */ __name((o) => {
        Object.assign(overrides, o);
        cache = {};
      }, "configure"),
      reset: /* @__PURE__ */ __name(() => {
        for (const k of Object.keys(overrides)) delete overrides[k];
        cache = {};
      }, "reset"),
      firestore,
      verifier,
      sendEachForMulticast,
      googleGet,
      projectId,
      validProject,
      FieldValue,
      Timestamp,
      simulationEligible,
      logDiagnostics,
      SIM_PROJECT,
      SIM_ENVIRONMENT
    };
  }
});

// src/shims/admin-auth.cjs
var require_admin_auth = __commonJS({
  "src/shims/admin-auth.cjs"(exports2) {
    "use strict";
    var runtime2 = require_runtime();
    exports2.getAuth = () => ({ verifyIdToken: /* @__PURE__ */ __name((token, checkRevoked) => runtime2.verifier().verifyIdToken(token, checkRevoked), "verifyIdToken") });
  }
});

// src/shims/admin-firestore.cjs
var require_admin_firestore = __commonJS({
  "src/shims/admin-firestore.cjs"(exports2) {
    "use strict";
    var runtime2 = require_runtime();
    exports2.getFirestore = (app) => runtime2.firestore(app && app.options && app.options.projectId);
    exports2.FieldValue = runtime2.FieldValue;
    exports2.Timestamp = runtime2.Timestamp;
  }
});

// src/shims/admin-messaging.cjs
var require_admin_messaging = __commonJS({
  "src/shims/admin-messaging.cjs"(exports2) {
    "use strict";
    var runtime2 = require_runtime();
    exports2.getMessaging = () => ({ sendEachForMulticast: /* @__PURE__ */ __name((msg) => runtime2.sendEachForMulticast(msg), "sendEachForMulticast") });
  }
});

// src/shims/google-auth-library.cjs
var require_google_auth_library = __commonJS({
  "src/shims/google-auth-library.cjs"(exports2) {
    "use strict";
    var runtime2 = require_runtime();
    exports2.GoogleAuth = class GoogleAuth {
      static {
        __name(this, "GoogleAuth");
      }
      constructor(opts = {}) {
        this.scopes = opts.scopes || [];
      }
      async getClient() {
        return { request: /* @__PURE__ */ __name(({ url }) => runtime2.googleGet(url, this.scopes), "request") };
      }
    };
  }
});

// ../functions/domain.js
var require_domain = __commonJS({
  "../functions/domain.js"(exports2, module2) {
    "use strict";
    var crypto2 = require("node:crypto");
    function fail(message, status = 400) {
      const error = new Error(message);
      error.status = status;
      throw error;
    }
    __name(fail, "fail");
    function id(value) {
      if (typeof value !== "string" || !/^[A-Za-z0-9_-]{1,160}$/.test(value)) fail("Invalid identifier.");
      return value;
    }
    __name(id, "id");
    function integer(value, min, max) {
      if (!Number.isInteger(value) || value < min || value > max) fail("Invalid number.");
      return value;
    }
    __name(integer, "integer");
    function text(value, max = 200) {
      if (typeof value !== "string" || value.length > max) fail("Invalid text.");
      return value.trim();
    }
    __name(text, "text");
    function day(now, offset = 0) {
      return new Date(now.getTime() + offset * 6e4).toISOString().slice(0, 10);
    }
    __name(day, "day");
    function week(date) {
      const d = /* @__PURE__ */ new Date(date + "T12:00:00Z");
      d.setUTCDate(d.getUTCDate() - (d.getUTCDay() + 6) % 7);
      return d.toISOString().slice(0, 10);
    }
    __name(week, "week");
    function seven(value) {
      return Array.from({ length: 7 }, (_, i) => Number.isFinite(value?.[i]) ? Math.max(0, Math.trunc(value[i])) : 0);
    }
    __name(seven, "seven");
    function normalize(child, today) {
      const c = { ...child };
      c.weeklyPoints = seven(c.weeklyPoints);
      c.weeklyTasks = seven(c.weeklyTasks);
      c.completedTaskIds = [...c.completedTaskIds || []];
      c.pendingTaskIds = [...c.pendingTaskIds || []];
      if (!c.statsWeek) {
        c.legacyWeeklyPoints = c.weeklyPoints;
        c.legacyWeeklyTasks = c.weeklyTasks;
      }
      if (c.statsWeek !== week(today)) {
        c.weeklyPoints = seven([]);
        c.weeklyTasks = seven([]);
        c.statsWeek = week(today);
      }
      if (c.statsDate !== today) {
        c.todayTasks = 0;
        c.statsDate = today;
      }
      if (c.taskDate && c.taskDate !== today) c.completedTaskIds = [];
      c.taskDate = today;
      return c;
    }
    __name(normalize, "normalize");
    function award(child, points, tasks, today) {
      const c = normalize(child, today);
      const index = ((/* @__PURE__ */ new Date(today + "T12:00:00Z")).getUTCDay() + 6) % 7;
      c.points = Math.max(0, (c.points || 0) + points);
      c.level = Math.floor(c.points / 100) + 1;
      c.tasksCompleted = (c.tasksCompleted || 0) + tasks;
      c.todayTasks = (c.todayTasks || 0) + tasks;
      c.weeklyPoints[index] += Math.max(0, points);
      c.weeklyTasks[index] += tasks;
      if (points > 0 || tasks > 0) {
        if (c.lastActiveDate !== today) {
          const previous = /* @__PURE__ */ new Date(today + "T12:00:00Z");
          previous.setUTCDate(previous.getUTCDate() - 1);
          c.streak = c.lastActiveDate === previous.toISOString().slice(0, 10) ? (c.streak || 0) + 1 : 1;
        }
        c.lastActiveDate = today;
      }
      return c;
    }
    __name(award, "award");
    var defaultRewardIds = ["r1", "r2", "r3", "r4", "r5", "r6"];
    function pinMatches(input, stored) {
      if (!/^\d{4}$/.test(input) || !/^\d{4}$/.test(stored || "")) return false;
      return crypto2.timingSafeEqual(Buffer.from(input), Buffer.from(stored));
    }
    __name(pinMatches, "pinMatches");
    function activeSubscription(data, now = Date.now()) {
      const valid = [
        "SUBSCRIPTION_STATE_ACTIVE",
        "SUBSCRIPTION_STATE_IN_GRACE_PERIOD",
        "SUBSCRIPTION_STATE_CANCELED"
      ].includes(data.subscriptionState);
      const products = ["starkids_premium_monthly", "starkids_premium_yearly"];
      const expiry = Math.max(0, ...(data.lineItems || []).filter((item) => products.includes(item.productId)).map((item) => Date.parse(item.expiryTime) || 0));
      return { active: valid && expiry > now, expiry };
    }
    __name(activeSubscription, "activeSubscription");
    module2.exports = { fail, id, integer, text, day, week, seven, normalize, award, pinMatches, activeSubscription, defaultRewardIds };
  }
});

// ../functions/ssv.js
var require_ssv = __commonJS({
  "../functions/ssv.js"(exports2, module2) {
    "use strict";
    var crypto2 = require("node:crypto");
    var KEYS_URL = "https://www.gstatic.com/admob/reward/verifier-keys.json";
    var TAIL = /^signature=([A-Za-z0-9_-]+)&key_id=(\d+)$/;
    function splitSignedQuery(rawQuery) {
      if (typeof rawQuery !== "string") return null;
      const at = rawQuery.indexOf("&signature=");
      if (at < 1) return null;
      const tail = TAIL.exec(rawQuery.slice(at + 1));
      if (!tail) return null;
      return { content: rawQuery.slice(0, at), signature: tail[1], keyId: tail[2] };
    }
    __name(splitSignedQuery, "splitSignedQuery");
    function verifySignedQuery(rawQuery, keys) {
      const parts = splitSignedQuery(rawQuery);
      if (!parts) return null;
      const pem = keys[parts.keyId];
      if (!pem) return null;
      let ok = false;
      try {
        ok = crypto2.verify(
          "sha256",
          Buffer.from(parts.content, "utf8"),
          pem,
          Buffer.from(parts.signature, "base64url")
        );
      } catch (_) {
        ok = false;
      }
      if (!ok) return null;
      const params = {};
      for (const [k, v] of new URLSearchParams(parts.content)) params[k] = v;
      return params;
    }
    __name(verifySignedQuery, "verifySignedQuery");
    var cache = { at: 0, keys: {} };
    async function loadKeys(force = false, fetchJson = defaultFetch) {
      const age = Date.now() - cache.at;
      if (!force && age < 864e5 && Object.keys(cache.keys).length) return cache.keys;
      if (force && age < 6e4) return cache.keys;
      const body = await fetchJson(KEYS_URL);
      const keys = {};
      for (const k of body.keys || []) keys[String(k.keyId)] = k.pem;
      cache = { at: Date.now(), keys };
      return keys;
    }
    __name(loadKeys, "loadKeys");
    async function defaultFetch(url) {
      const response = await fetch(url);
      if (!response.ok) throw new Error("Could not load AdMob verifier keys.");
      return response.json();
    }
    __name(defaultFetch, "defaultFetch");
    function resetKeyCache() {
      cache = { at: 0, keys: {} };
    }
    __name(resetKeyCache, "resetKeyCache");
    module2.exports = { splitSignedQuery, verifySignedQuery, loadKeys, resetKeyCache, KEYS_URL };
  }
});

// ../functions/migration.js
var require_migration = __commonJS({
  "../functions/migration.js"(exports2, module2) {
    "use strict";
    var DAY = 864e5;
    var POLICY = Object.freeze({
      monitorDays: 30,
      // server must have been watching this family this long
      quietDays: 30,
      // no legacy activity signal for this long
      soakDays: 30,
      // v2.1 parent first seen at least this long ago
      v21RecentDays: 14,
      // and seen again this recently
      dormantDays: 90,
      // an unresolved legacy device idle this long may be written off...
      reminderGraceDays: 14,
      // ...only if reminders went out this long ago with no response
      holdDays: 7,
      // eligible must stay true this long before activation
      reminderEveryDays: 14,
      maxReminders: 6
    });
    var SERVER_ONLY_CHILD_FIELDS = Object.freeze(
      ["migrationVersion", "statsDate", "statsWeek", "legacyWeeklyPoints", "salahDate"]
    );
    function detectChildLegacyWrite(before, after) {
      if (!before || !after) return false;
      const had = SERVER_ONLY_CHILD_FIELDS.some((k) => before[k] !== void 0);
      const has = SERVER_ONLY_CHILD_FIELDS.some((k) => after[k] !== void 0);
      return had && !has;
    }
    __name(detectChildLegacyWrite, "detectChildLegacyWrite");
    var isLegacyNotification = /* @__PURE__ */ __name((n) => !!n && n.category === void 0, "isLegacyNotification");
    var isLegacyToken = /* @__PURE__ */ __name((d) => !!d && d.ownerUid === void 0, "isLegacyToken");
    function evaluateEligibility(facts, now, policy = POLICY) {
      const s = facts.state || {};
      const reasons = [];
      if (facts.strict) return { decision: "strict", reasons: ["already-strict"], dormantUnresolved: 0 };
      const unknown = [], blocked = [];
      if (!(facts.childCount > 0)) unknown.push("no-children");
      if (!s.v21FirstAt) unknown.push("no-v21-parent-seen");
      else {
        if (now - s.v21FirstAt < policy.soakDays * DAY) unknown.push("v21-soak-incomplete");
        if (!s.v21LastAt || now - s.v21LastAt > policy.v21RecentDays * DAY) unknown.push("v21-not-recent");
      }
      if (!s.monitorSince) unknown.push("monitoring-not-started");
      else if (now - s.monitorSince < policy.monitorDays * DAY) unknown.push("monitoring-window-incomplete");
      if (s.legacyLastSeenAt && now - s.legacyLastSeenAt < policy.quietDays * DAY) blocked.push("legacy-activity-recent");
      const unresolved = [];
      for (const t of facts.legacyTokens || []) if (!t.matched) unresolved.push({ kind: "token", lastSeenAt: t.lastSeenAt });
      for (const m of facts.legacyMembers || []) unresolved.push({ kind: "member", lastSeenAt: m.createdAt });
      let dormant = 0;
      const reminded = s.reminderFirstAt && now - s.reminderFirstAt >= policy.reminderGraceDays * DAY && (s.reminderCount || 0) >= 1 && !(s.legacyLastSeenAt && s.legacyLastSeenAt >= s.reminderFirstAt);
      for (const u of unresolved) {
        const idleSince = Math.max(u.lastSeenAt || 0, s.legacyLastSeenAt || 0);
        if (reminded && idleSince && now - idleSince >= policy.dormantDays * DAY) dormant++;
        else blocked.push("unresolved-legacy-" + u.kind);
      }
      const uniq = /* @__PURE__ */ __name((a) => [...new Set(a)], "uniq");
      if (unknown.length) return { decision: "unknown", reasons: uniq([...unknown, ...blocked]), dormantUnresolved: dormant };
      if (blocked.length) return { decision: "blocked", reasons: uniq(blocked), dormantUnresolved: dormant };
      if (!s.candidateSince || now - s.candidateSince < policy.holdDays * DAY) {
        return { decision: "candidate", reasons: ["hold-period"], dormantUnresolved: dormant };
      }
      return { decision: "eligible", reasons: dormant ? ["dormant-devices-written-off"] : [], dormantUnresolved: dormant };
    }
    __name(evaluateEligibility, "evaluateEligibility");
    function reminderDue(facts, evaluation, now, policy = POLICY) {
      const s = facts.state || {};
      if (facts.strict) return false;
      if ((s.reminderCount || 0) >= policy.maxReminders) return false;
      if (s.reminderLastAt && now - s.reminderLastAt < policy.reminderEveryDays * DAY) return false;
      return evaluation.reasons.some((r) => r === "legacy-activity-recent" || r.startsWith("unresolved-legacy-"));
    }
    __name(reminderDue, "reminderDue");
    module2.exports = {
      DAY,
      POLICY,
      SERVER_ONLY_CHILD_FIELDS,
      detectChildLegacyWrite,
      isLegacyNotification,
      isLegacyToken,
      evaluateEligibility,
      reminderDue
    };
  }
});

// ../functions/index.js
var require_functions = __commonJS({
  "../functions/index.js"(exports2) {
    "use strict";
    var { onRequest } = require_functions_https();
    var { onDocumentCreated, onDocumentWritten } = require_functions_firestore();
    var { onSchedule } = require_functions_scheduler();
    var { initializeApp } = require_admin_app();
    var { getAuth } = require_admin_auth();
    var { getFirestore } = require_admin_firestore();
    var { getMessaging } = require_admin_messaging();
    var { GoogleAuth } = require_google_auth_library();
    var crypto2 = require("node:crypto");
    var D = require_domain();
    var SSV = require_ssv();
    initializeApp();
    var db = getFirestore();
    var hash = /* @__PURE__ */ __name((s) => crypto2.createHash("sha256").update(s).digest("hex"), "hash");
    var ref = /* @__PURE__ */ __name((uid, collection, id) => db.doc("parents/" + uid + "/" + collection + "/" + id), "ref");
    var clockOverride = null;
    var nowDate = /* @__PURE__ */ __name(() => clockOverride ? clockOverride() : /* @__PURE__ */ new Date(), "nowDate");
    var usageRef = /* @__PURE__ */ __name((uid, childId) => ref(uid, "usage", childId), "usageRef");
    function resolveOffset(settings, data) {
      if (Number.isInteger(settings?.utcOffsetMinutes)) return { offset: settings.utcOffsetMinutes, persist: false };
      const v = data?.utcOffsetMinutes;
      return Number.isInteger(v) && v >= -720 && v <= 840 ? { offset: v, persist: true } : { offset: 0, persist: false };
    }
    __name(resolveOffset, "resolveOffset");
    var pick = /* @__PURE__ */ __name((data, fields) => Object.fromEntries(fields.filter((k) => data[k] !== void 0).map((k) => [k, data[k]])), "pick");
    var exists = /* @__PURE__ */ __name((snap) => {
      if (!snap.exists) D.fail("This item is no longer available.", 404);
      return snap.data();
    }, "exists");
    var applies = /* @__PURE__ */ __name((data, childId) => data.assignedTo === "all" || data.assignedTo === childId, "applies");
    function parentOnly(ctx) {
      if (!ctx.parent) D.fail("A parent account is required.", 403);
    }
    __name(parentOnly, "parentOnly");
    function ownChild(ctx, childId) {
      D.id(childId);
      if (!ctx.parent && ctx.childId !== childId) D.fail("This child is not part of your session.", 403);
    }
    __name(ownChild, "ownChild");
    async function rateLimit(key, max, windowMs) {
      const r = db.doc("_rateLimits/" + hash(key));
      const allowed = await db.runTransaction(async (t) => {
        const s = await t.get(r);
        const d = s.data() || {};
        const reset = !d.until || d.until < Date.now();
        const count = reset ? 1 : (d.count || 0) + 1;
        t.set(r, { count, until: reset ? Date.now() + windowMs : d.until });
        return count <= max;
      });
      if (!allowed) D.fail("Too many attempts. Please wait and try again.", 429);
    }
    __name(rateLimit, "rateLimit");
    async function context(auth, uid) {
      D.id(uid);
      const parent = auth.uid === uid && auth.firebase?.sign_in_provider !== "anonymous";
      if (parent) return { uid, parent: true };
      const member = (await ref(uid, "members", auth.uid).get()).data();
      if (!member?.verified || !member.childId) D.fail("Please sign in with your family code and PIN again.", 403);
      return { uid, parent: false, childId: member.childId };
    }
    __name(context, "context");
    async function enrollment(auth, op, data, ip) {
      await rateLimit("enroll-user:" + auth.uid, 30, 15 * 6e4);
      await rateLimit("enroll-ip:" + ip, 100, 15 * 6e4);
      const code = D.text(data.code, 6).toUpperCase();
      if (!/^[A-Z2-9]{6}$/.test(code)) D.fail("Check your family code.");
      const family = (await db.doc("familyCodes/" + code).get()).data();
      if (!family) D.fail("Check your family code and try again.", 404);
      const uid = D.id(family.uid);
      if (op === "familyLookup") {
        const kids = await db.collection("parents/" + uid + "/children").get();
        return { uid, children: kids.docs.map((s) => pick(
          { ...s.data(), id: s.id },
          ["id", "name", "emoji", "colorValue"]
        )) };
      }
      const childId = D.id(data.childId);
      await rateLimit("pin-family:" + uid + ":" + childId, 10, 15 * 6e4);
      const child = (await ref(uid, "children", childId).get()).data();
      if (!child || !D.pinMatches(D.text(data.pin, 4), child.pin)) D.fail("Incorrect PIN. Please try again.", 403);
      await ref(uid, "members", auth.uid).set({ childId, verified: true, joinedAt: (/* @__PURE__ */ new Date()).toISOString() });
      return { uid, childId };
    }
    __name(enrollment, "enrollment");
    async function playStatus(token, uid) {
      const auth = new GoogleAuth({ scopes: ["https://www.googleapis.com/auth/androidpublisher"] });
      const client = await auth.getClient();
      const response = await client.request({ url: "https://androidpublisher.googleapis.com/androidpublisher/v3/applications/com.starkids.star_kids/purchases/subscriptionsv2/tokens/" + encodeURIComponent(token) });
      const account = response.data.externalAccountIdentifiers?.obfuscatedExternalAccountId;
      if (account && account !== uid && account !== hash(uid)) D.fail("This purchase belongs to a different account.", 403);
      return D.activeSubscription(response.data);
    }
    __name(playStatus, "playStatus");
    async function entitlement(ctx, data, lookup = playStatus, gate) {
      parentOnly(ctx);
      const r = ref(ctx.uid, "entitlements", "current");
      const privateRef = ref(ctx.uid, "private", "subscription");
      let token = data.purchaseToken;
      if (token !== void 0) token = D.text(token, 8192);
      else token = (await privateRef.get()).data()?.purchaseToken;
      if (!token) {
        const existing = await r.get();
        if (!existing.exists || existing.data().status === "free") {
          await gate;
          await r.set({ status: "free", checkedAt: Date.now(), validUntil: 0 }, { merge: true });
        }
        return { ok: true };
      }
      const status = await lookup(token, ctx.uid);
      const owner = db.doc("_purchaseOwners/" + hash(token));
      await db.runTransaction(async (t) => {
        const s = await t.get(owner);
        const current = (await t.get(r)).data();
        const stored = (await t.get(privateRef)).data();
        if (s.exists && s.data().uid !== ctx.uid) D.fail("This subscription belongs to another family.", 403);
        await gate;
        t.set(owner, { uid: ctx.uid });
        if (stored?.purchaseToken !== token && current?.status === "premium" && current.validUntil > Date.now() && (!status.active || current.validUntil > status.expiry)) return;
        t.set(privateRef, { purchaseToken: token }, { merge: true });
        t.set(r, {
          status: status.active ? "premium" : "free",
          checkedAt: Date.now(),
          validUntil: status.expiry
        });
      });
      return { ok: true, active: status.active };
    }
    __name(entitlement, "entitlement");
    var MIGRATION_MARKER = { migrationVersion: 21 };
    async function bootstrap(ctx, data) {
      parentOnly(ctx);
      const settings = ref(ctx.uid, "config", "settings");
      const offset = data.utcOffsetMinutes !== void 0 ? D.integer(data.utcOffsetMinutes, -720, 840) : void 0;
      const saveBasics = db.runTransaction(async (t) => {
        const snap = await t.get(settings);
        const s = snap.data() || {
          requireApproval: true,
          notifyTaskDone: true,
          notifyRewardReq: true,
          notifyStreak: false,
          restrictGames: false
        };
        if (offset !== void 0) s.utcOffsetMinutes = offset;
        t.set(settings, s, { merge: true });
        t.set(ref(ctx.uid, "config", "childSettings"), pick(
          s,
          ["requireApproval", "restrictGames", "utcOffsetMinutes"]
        ));
      });
      const skipped = new Error("skipped: settings were not saved");
      const gate = saveBasics.then(() => {
      }, () => {
        throw skipped;
      });
      gate.catch(() => {
      });
      const quiet = /* @__PURE__ */ __name((label) => (e) => {
        if (e !== skipped) console.error(label, e.message);
      }, "quiet");
      const noteAdoption = noteV21Parent(ctx.uid, Date.now(), gate).catch(quiet("Migration note failed"));
      const refreshEntitlement = entitlement(ctx, {}, void 0, gate).catch(quiet("Deferred entitlement refresh"));
      const [basics] = await Promise.allSettled([saveBasics, noteAdoption, refreshEntitlement]);
      if (basics.status === "rejected") throw basics.reason;
      return { ok: true };
    }
    __name(bootstrap, "bootstrap");
    var MIG = require_migration();
    var migRef = /* @__PURE__ */ __name((uid) => ref(uid, "config", "migration"), "migRef");
    async function mergeMigrationState(uid, fn, gate) {
      await db.runTransaction(async (t) => {
        const cur = (await t.get(migRef(uid))).data() || {};
        const next = fn(cur);
        if (next && Object.keys(next).length) {
          await gate;
          t.set(migRef(uid), next, { merge: true });
        }
      });
    }
    __name(mergeMigrationState, "mergeMigrationState");
    var later = /* @__PURE__ */ __name((cur, at) => Math.max(cur || 0, at), "later");
    var enrol = /* @__PURE__ */ __name((cur, atMs) => cur.strict || cur.nextCheckAt ? {} : { nextCheckAt: atMs }, "enrol");
    var SWEEP_RECHECK_MS = 864e5;
    async function recordLegacySignal(uid, kind, atMs = Date.now()) {
      console.log("Legacy signal", { uid, kind });
      await mergeMigrationState(uid, (cur) => ({
        legacyLastSeenAt: later(cur.legacyLastSeenAt, atMs),
        legacyLastKind: kind,
        monitorSince: cur.monitorSince || atMs,
        ...enrol(cur, atMs)
      }));
    }
    __name(recordLegacySignal, "recordLegacySignal");
    async function noteV21Parent(uid, atMs = Date.now(), gate) {
      await mergeMigrationState(uid, (cur) => cur.v21LastAt && atMs - cur.v21LastAt < 36e5 ? null : { v21FirstAt: cur.v21FirstAt || atMs, v21LastAt: atMs, monitorSince: cur.monitorSince || atMs, ...enrol(cur, atMs) }, gate);
    }
    __name(noteV21Parent, "noteV21Parent");
    async function collectMigrationFacts(uid) {
      const [mig, kids, tokens, members] = await Promise.all([
        migRef(uid).get(),
        db.collection("parents/" + uid + "/children").get(),
        db.collection("parents/" + uid + "/deviceTokens").get(),
        db.collection("parents/" + uid + "/members").get()
      ]);
      const m = mig.data() || {};
      const v21Tokens = new Set(tokens.docs.map((d) => d.data()).filter((d) => !MIG.isLegacyToken(d)).map((d) => d.token));
      return {
        strict: m.strict === true,
        childCount: kids.size,
        state: m,
        legacyTokens: tokens.docs.filter((d) => MIG.isLegacyToken(d.data())).map((d) => ({
          token: d.data().token,
          lastSeenAt: d.updateTime.toMillis(),
          matched: v21Tokens.has(d.data().token)
        })),
        legacyMembers: members.docs.filter((d) => d.data().verified !== true).map((d) => ({
          uid: d.id,
          createdAt: d.createTime.toMillis()
        }))
      };
    }
    __name(collectMigrationFacts, "collectMigrationFacts");
    async function activateFamily(uid, { source, expectedLegacyLastSeenAt } = {}) {
      return db.runTransaction(async (t) => {
        const m = (await t.get(migRef(uid))).data() || {};
        if (source === "auto" && (m.legacyLastSeenAt || 0) !== (expectedLegacyLastSeenAt || 0)) return { activated: false, reason: "legacy-signal-arrived" };
        const kids = await t.get(db.collection("parents/" + uid + "/children"));
        for (const k of kids.docs) if (k.data().migrationVersion === void 0) t.set(k.ref, MIGRATION_MARKER, { merge: true });
        if (m.strict !== true) t.set(migRef(uid), { strict: true, activatedAt: nowDate().getTime(), activatedBy: source || "operator" }, { merge: true });
        return { activated: true, alreadyActive: m.strict === true };
      });
    }
    __name(activateFamily, "activateFamily");
    async function sendUpdateReminders(uid, atMs) {
      const day = new Date(atMs).toISOString().slice(0, 10).replace(/-/g, "");
      const kids = await db.collection("parents/" + uid + "/children").get();
      const base = { emoji: "\u2B06\uFE0F", read: false, time: new Date(atMs).toISOString(), category: "update" };
      const batch = db.batch();
      const add = /* @__PURE__ */ __name((id, extra) => batch.set(ref(uid, "notifications", id), { id, ...base, ...extra }), "add");
      add("n_update_" + day + "_parent", {
        audience: "parent",
        childId: "",
        title: "Update StarKids",
        body: "A new version is available. Update on every device soon so tasks and stars keep syncing."
      });
      for (const k of kids.docs) add("n_update_" + day + "_" + k.id, {
        audience: "child",
        childId: k.id,
        title: "Update StarKids",
        body: "Ask a parent to update the app so your stars keep working."
      });
      await batch.commit();
      await mergeMigrationState(uid, (cur) => ({
        reminderFirstAt: cur.reminderFirstAt || atMs,
        reminderLastAt: atMs,
        reminderCount: (cur.reminderCount || 0) + 1
      }));
    }
    __name(sendUpdateReminders, "sendUpdateReminders");
    async function migrationFlags() {
      const f = (await db.doc("_system/migration").get()).data() || {};
      return { autoActivate: f.autoActivate === true, reminders: f.reminders === true };
    }
    __name(migrationFlags, "migrationFlags");
    async function migrationSweep({ uids, apply = false, now = Date.now() } = {}) {
      const flags = apply ? await migrationFlags() : { autoActivate: false, reminders: false };
      if (!Array.isArray(uids)) throw new Error("migrationSweep needs explicit uids; use migrationSweepPage");
      const list = uids;
      const results = [];
      for (const uid of list) {
        let facts = await collectMigrationFacts(uid);
        if (apply && !facts.strict && !facts.state.monitorSince) {
          await mergeMigrationState(uid, () => ({ monitorSince: now }));
          facts = await collectMigrationFacts(uid);
        }
        const ev = MIG.evaluateEligibility(facts, now);
        const out = { uid, decision: ev.decision, reasons: ev.reasons, action: "none" };
        if (apply && !facts.strict) {
          if (ev.decision === "candidate" && !facts.state.candidateSince) {
            await mergeMigrationState(uid, () => ({ candidateSince: now }));
            out.action = "candidate-started";
          } else if (ev.decision !== "candidate" && ev.decision !== "eligible" && facts.state.candidateSince) {
            await migRef(uid).update({ candidateSince: require_admin_firestore().FieldValue.delete() });
            out.action = "candidate-cleared";
          }
          if (flags.reminders && MIG.reminderDue(facts, ev, now)) {
            await sendUpdateReminders(uid, now);
            out.action = "reminder-sent";
          }
          if (ev.decision === "eligible" && flags.autoActivate) {
            const r = await activateFamily(uid, { source: "auto", expectedLegacyLastSeenAt: facts.state.legacyLastSeenAt });
            out.action = r.activated ? "activated" : "activation-aborted:" + r.reason;
          } else if (ev.decision === "eligible") out.action = "eligible-activation-disabled";
        }
        results.push(out);
      }
      return results;
    }
    __name(migrationSweep, "migrationSweep");
    async function migrationSweepPage({ limit = 100, after = null, apply = false, now = Date.now() } = {}) {
      let q = db.collectionGroup("config").where("nextCheckAt", "<=", now).orderBy("nextCheckAt").limit(Math.min(limit, 500));
      if (after) q = q.startAfter(await db.doc(after).get());
      const snaps = (await q.get()).docs.filter((d) => d.id === "migration");
      const uids = snaps.map((d) => d.ref.parent.parent.id);
      const results = await migrationSweep({ uids, apply, now });
      if (apply) {
        const { FieldValue } = require_admin_firestore();
        for (const r of results) {
          await migRef(r.uid).set({ nextCheckAt: r.decision === "strict" ? FieldValue.delete() : now + SWEEP_RECHECK_MS }, { merge: true });
        }
      }
      return { results, next: snaps.length >= Math.min(limit, 500) ? snaps[snaps.length - 1].ref.path : null };
    }
    __name(migrationSweepPage, "migrationSweepPage");
    var AD_KINDS = ["dailyTask", "quickTask", "gameRound"];
    var AD_CHALLENGE_TTL_MS = 30 * 6e4;
    var GAME_SOURCES = ["Memory Match", "Puzzle Rush", "Brain Teaser", "Spot the Diff", "GK Quiz", "Maths", "Pattern Game", "Number Ninja"];
    var GAME_MAX_LEGACY = {
      "Memory Match": 72,
      "Puzzle Rush": 100,
      "Spot the Diff": 70,
      "Brain Teaser": 70,
      "Pattern Game": 70,
      "GK Quiz": 110,
      "Maths": 3,
      "Number Ninja": 150
    };
    var GAME_MAX_V2 = {
      "Memory Match": 66,
      "Puzzle Rush": 80,
      "Spot the Diff": 66,
      "Brain Teaser": 66,
      "Pattern Game": 66,
      "GK Quiz": 88,
      "Maths": 9,
      "Number Ninja": 100
    };
    var GAME_IDS = {
      "Memory Match": "memory_match",
      "Puzzle Rush": "puzzle_rush",
      "Spot the Diff": "spot_diff",
      "Brain Teaser": "brain_teaser",
      "Pattern Game": "pattern_game",
      "GK Quiz": "gk_quiz",
      "Maths": "maths",
      "Number Ninja": "number_ninja"
    };
    var GAME_STAR_CAP_DEFAULT = 200;
    var GAME_STAR_CAP_MIN = 50;
    var GAME_STAR_CAP_MAX = 500;
    var PROGRESS_MAX_LEVEL = 30;
    var PROGRESS_RING = 300;
    var PROGRESS_NEW_PER_AWARD = 60;
    var progressRef = /* @__PURE__ */ __name((uid, childId) => ref(uid, "gameProgress", childId), "progressRef");
    var gameStarCap = /* @__PURE__ */ __name((settings) => Number.isInteger(settings?.gameStarCap) && settings.gameStarCap >= GAME_STAR_CAP_MIN && settings.gameStarCap <= GAME_STAR_CAP_MAX ? settings.gameStarCap : GAME_STAR_CAP_DEFAULT, "gameStarCap");
    var gameStarsEarned = /* @__PURE__ */ __name((u, today) => u?.gameStarsDate === today ? u.gameStarsEarned || 0 : 0, "gameStarsEarned");
    function cleanProgress(doc) {
      const levels = {}, seen = {};
      for (const id of Object.values(GAME_IDS)) {
        const l = doc?.levels?.[id];
        if (Number.isInteger(l) && l >= 1 && l <= PROGRESS_MAX_LEVEL) levels[id] = l;
        const ring = doc?.seen?.[id];
        if (Array.isArray(ring)) seen[id] = ring.filter((h) => typeof h === "string").slice(-PROGRESS_RING);
      }
      return { levels, seen };
    }
    __name(cleanProgress, "cleanProgress");
    function mergeProgress(old, gameName, data) {
      const p = cleanProgress(old), id = GAME_IDS[gameName];
      if (data.v !== 2) return p;
      const perf = typeof data.perf === "number" && data.perf >= 0 && data.perf <= 1 ? data.perf : 0;
      const stages = Number.isInteger(data.stages) && data.stages >= 1 && data.stages <= 8 ? data.stages : 0;
      const level = p.levels[id] || 1;
      p.levels[id] = perf >= 0.8 && stages >= 2 ? Math.min(PROGRESS_MAX_LEVEL, level + 1) : level;
      const wellFormed = Array.isArray(data.seen) ? data.seen.filter((h) => typeof h === "string" && /^[A-Za-z0-9_-]{4,12}$/.test(h)).slice(0, PROGRESS_NEW_PER_AWARD) : [];
      const fresh = wellFormed.filter((h, i) => wellFormed.lastIndexOf(h) === i);
      if (fresh.length) {
        const ring = (p.seen[id] || []).filter((h) => !fresh.includes(h)).concat(fresh);
        p.seen[id] = ring.slice(-PROGRESS_RING);
      }
      return p;
    }
    __name(mergeProgress, "mergeProgress");
    var challengeRef = /* @__PURE__ */ __name((id) => db.doc("_adChallenges/" + id), "challengeRef");
    function rewardedAdUnits() {
      return (process.env.ADMOB_REWARDED_AD_UNITS || "").split(",").map((s) => s.trim()).filter(Boolean);
    }
    __name(rewardedAdUnits, "rewardedAdUnits");
    async function planAdUnlock(t, uid, kind, scope, source, data) {
      const premium = (await t.get(ref(uid, "entitlements", "current"))).data();
      if (premium?.status === "premium" && premium.validUntil > Date.now()) return { writes: [], played: 0 };
      const settings = (await t.get(ref(uid, "config", "settings"))).data() || {};
      const today = D.day(nowDate(), resolveOffset(settings, data).offset);
      if (kind === "dailyTask") {
        const kids = scope === "all" ? (await t.get(db.collection("parents/" + uid + "/children"))).docs : [await t.get(ref(uid, "children", scope))].filter((s) => s.exists);
        const writes = [];
        for (const k of kids) {
          const u2 = (await t.get(usageRef(uid, k.id))).data() || {};
          const fresh2 = u2.dailyTaskUsageDate === today;
          const count = fresh2 ? u2.dailyTaskCount || 0 : 0, unlocks2 = fresh2 ? u2.dailyTaskAdUnlocks || 0 : 0;
          if (count >= 6 + unlocks2) writes.push([usageRef(uid, k.id), { ...u2, dailyTaskUsageDate: today, dailyTaskCount: count, dailyTaskAdUnlocks: unlocks2 + 1 }]);
        }
        return { writes, played: 0 };
      }
      if (kind === "quickTask") {
        const qRef = ref(uid, "config", "usage");
        const u2 = (await t.get(qRef)).data() || {};
        const fresh2 = u2.quickTaskUsageDate === today;
        const count = fresh2 ? u2.quickTaskCount || 0 : 0, unlocks2 = fresh2 ? u2.quickTaskAdUnlocks || 0 : 0;
        return { writes: count >= 2 + unlocks2 ? [[qRef, { ...u2, quickTaskUsageDate: today, quickTaskCount: count, quickTaskAdUnlocks: unlocks2 + 1 }]] : [], played: count };
      }
      if (!(await t.get(ref(uid, "children", scope))).exists) return { writes: [], played: 0 };
      const gRef = usageRef(uid, scope);
      const u = (await t.get(gRef)).data() || {};
      const fresh = u.gameRoundUsageDate === today;
      const counts = fresh ? u.gameRoundCounts || {} : {};
      const unlocks = fresh ? u.gameRoundAdUnlocks || {} : {};
      const played = counts[source] || 0;
      if (played < 3 + (unlocks[source] || 0)) return { writes: [], played };
      return { writes: [[gRef, {
        ...u,
        gameRoundUsageDate: today,
        gameRoundCounts: counts,
        gameRoundAdUnlocks: { ...unlocks, [source]: (unlocks[source] || 0) + 1 }
      }]], played };
    }
    __name(planAdUnlock, "planAdUnlock");
    function adScope(ctx, data) {
      const kind = D.text(data.kind, 20);
      if (!AD_KINDS.includes(kind)) D.fail("Unknown unlock type.");
      if (kind === "quickTask") {
        parentOnly(ctx);
        return { kind, scope: "family" };
      }
      if (kind === "dailyTask") {
        parentOnly(ctx);
        return { kind, scope: data.childId === "all" ? "all" : D.id(data.childId) };
      }
      const childId = D.id(data.childId);
      ownChild(ctx, childId);
      const source = D.text(data.source, 100);
      const game = GAME_SOURCES.find((g) => source.startsWith(g));
      if (!game) D.fail("Unknown learning game.");
      return { kind, scope: childId, source: game };
    }
    __name(adScope, "adScope");
    async function requestAdUnlock(ctx, authUid, data) {
      const { kind, scope, source } = adScope(ctx, data);
      const plan = await db.runTransaction((t) => planAdUnlock(t, ctx.uid, kind, scope, source, data));
      if (!plan.writes.length) return { ok: true, needed: false, played: plan.played };
      if (!rewardedAdUnits().length) D.fail("Bonus unlocks are not available right now. Please try again later or upgrade to Premium.", 424);
      await rateLimit("ad-request:" + authUid, 30, 10 * 6e4);
      const id = crypto2.randomBytes(24).toString("base64url");
      const now = Date.now();
      await challengeRef(id).create({
        familyUid: ctx.uid,
        authUid,
        kind,
        scope,
        source: source || "",
        status: "pending",
        createdAt: now,
        expiresAt: now + AD_CHALLENGE_TTL_MS
      });
      return { ok: true, needed: true, played: plan.played, challengeId: id, userId: authUid };
    }
    __name(requestAdUnlock, "requestAdUnlock");
    async function claimAdUnlock(ctx, authUid, data) {
      const id = D.id(data.challengeId);
      return db.runTransaction(async (t) => {
        const ch = (await t.get(challengeRef(id))).data();
        if (!ch || ch.familyUid !== ctx.uid || ch.authUid !== authUid) D.fail("Unlock not found.", 404);
        if (ch.status === "consumed") D.fail("This unlock was already used.", 409);
        if (ch.expiresAt < Date.now()) D.fail("This unlock expired. Please try again.", 410);
        if (ch.status !== "verified") D.fail("The ad has not been verified yet.", 409);
        const { writes } = await planAdUnlock(t, ctx.uid, ch.kind, ch.scope, ch.source || void 0);
        for (const [r, v] of writes) t.set(r, v);
        t.update(challengeRef(id), { status: "consumed", consumedAt: Date.now() });
        return { ok: true, granted: writes.length > 0 };
      });
    }
    __name(claimAdUnlock, "claimAdUnlock");
    async function recordVerifiedReward(params, now = Date.now()) {
      if (!rewardedAdUnits().includes(params.ad_unit)) return "wrong-ad-unit";
      if (!params.transaction_id || !/^[A-Za-z0-9_-]{1,160}$/.test(params.custom_data || "")) return "malformed";
      if (Math.abs(now - Number(params.timestamp)) > AD_CHALLENGE_TTL_MS) return "stale";
      const txRef = db.doc("_adTransactions/" + hash(params.transaction_id));
      return db.runTransaction(async (t) => {
        const [tx, chSnap] = await Promise.all([t.get(txRef), t.get(challengeRef(params.custom_data))]);
        if (tx.exists) return "replay";
        t.create(txRef, { seenAt: now, expireAt: new Date(now + 7 * 864e5) });
        const ch = chSnap.data();
        if (!ch || ch.status !== "pending" || ch.expiresAt < now || ch.authUid !== params.user_id) return "ignored";
        t.update(challengeRef(params.custom_data), { status: "verified", verifiedAt: now });
        return "verified";
      });
    }
    __name(recordVerifiedReward, "recordVerifiedReward");
    async function save(ctx, data) {
      const collection = data.collection;
      const allowed = {
        children: ["id", "name", "emoji", "colorValue", "pin", "photoData", "islamicLearningEnabled"],
        tasks: ["id", "title", "emoji", "points", "category", "assignedTo", "scheduleDays", "reminderHour"],
        rewards: ["id", "name", "emoji", "pointsCost", "category", "assignedTo", "colorValue", "description", "photoData"],
        events: ["id", "title", "emoji", "date", "time", "childId", "type", "points", "createdAt"],
        quickTasks: ["id", "childId", "title", "description", "timeLimitMinutes", "rewardStars", "createdAt"]
      };
      if (!allowed[collection]) D.fail("Unsupported collection.");
      const input = data.value || {};
      const id = D.id(input.id);
      const value = pick(input, allowed[collection]);
      if (collection !== "children") parentOnly(ctx);
      else ownChild(ctx, id);
      if (!ctx.parent) {
        if (typeof value.photoData !== "string" || value.photoData.length > 85e4) D.fail("Photo is too large.");
        for (const key of Object.keys(value)) if (!["id", "emoji", "photoData"].includes(key)) delete value[key];
      }
      for (const k of ["name", "title"]) if (value[k] !== void 0 && !D.text(value[k], 120)) D.fail("Enter a name or title.");
      for (const k of ["emoji", "category", "type"]) if (value[k] !== void 0) D.text(value[k], 80);
      if (value.description !== void 0) D.text(value.description, 1e3);
      if (value.photoData !== void 0 && (typeof value.photoData !== "string" || value.photoData.length > 85e4)) D.fail("Photo is too large.");
      if (value.pin !== void 0 && !/^\d{4}$/.test(value.pin)) D.fail("PIN must contain four digits.");
      if (value.islamicLearningEnabled !== void 0 && typeof value.islamicLearningEnabled !== "boolean") D.fail("Invalid setting.");
      if (value.date !== void 0 && (!/^\d{4}-\d{2}-\d{2}$/.test(value.date) || !Number.isFinite(Date.parse(value.date)))) D.fail("Invalid date.");
      if (value.time !== void 0 && value.time !== "" && !/^([01]\d|2[0-3]):[0-5]\d$/.test(value.time)) D.fail("Invalid time.");
      if (value.points !== void 0) D.integer(value.points, 0, 500);
      if (value.pointsCost !== void 0) D.integer(value.pointsCost, 1, 1e5);
      if (value.rewardStars !== void 0) D.integer(value.rewardStars, 1, 500);
      if (value.timeLimitMinutes !== void 0) D.integer(value.timeLimitMinutes, 1, 1440);
      if (value.assignedTo !== void 0 && value.assignedTo !== "all") D.id(value.assignedTo);
      if (value.childId !== void 0 && value.childId !== "all") D.id(value.childId);
      if (value.scheduleDays !== void 0) {
        if (!Array.isArray(value.scheduleDays) || value.scheduleDays.length > 7 || !value.scheduleDays.every((d) => Number.isInteger(d) && d >= 1 && d <= 7)) {
          D.fail("Invalid schedule.");
        }
      }
      if (value.reminderHour !== void 0 && !(Number.isInteger(value.reminderHour) && value.reminderHour >= -1 && value.reminderHour <= 23)) {
        D.fail("Invalid reminder time.");
      }
      const r = ref(ctx.uid, collection, id);
      await db.runTransaction(async (t) => {
        const [existing, premiumSnap] = await Promise.all([t.get(r), t.get(ref(ctx.uid, "entitlements", "current"))]);
        const premium = premiumSnap.data();
        const entitled = premium?.status === "premium" && premium.validUntil > Date.now();
        const usageLimited = !entitled && (collection === "tasks" || collection === "quickTasks");
        let recipients = null, childDocs = null, migrationSnap = null, settingsSnap = null, quickUsageSnap = null, rewardDocs = null;
        if (!existing.exists) {
          const rewardsRead = collection === "rewards" && !entitled;
          const [kids, mig, sSnap, qSnap, rSnap] = await Promise.all([
            t.get(db.collection("parents/" + ctx.uid + "/children")),
            collection === "children" ? t.get(ref(ctx.uid, "config", "migration")) : null,
            usageLimited ? t.get(ref(ctx.uid, "config", "settings")) : null,
            usageLimited && collection === "quickTasks" ? t.get(ref(ctx.uid, "config", "usage")) : null,
            rewardsRead ? t.get(db.collection("parents/" + ctx.uid + "/rewards")) : null
          ]);
          if (collection === "children") childDocs = kids;
          else recipients = kids;
          migrationSnap = mig;
          settingsSnap = sSnap;
          quickUsageSnap = qSnap;
          rewardDocs = rSnap;
        }
        let strictFamily = false;
        if (!existing.exists && collection === "children") {
          strictFamily = migrationSnap.data()?.strict === true;
          if (!entitled && childDocs.size >= 2) D.fail("Upgrade to Premium to add more.", 403);
        }
        if (usageLimited && !existing.exists) {
          const sRef = ref(ctx.uid, "config", "settings");
          const sData = settingsSnap.data() || {};
          const { offset, persist } = resolveOffset(sData, data);
          const today = D.day(nowDate(), offset);
          if (collection === "tasks") {
            const assignment = value.assignedTo || "all";
            const targets = (recipients?.docs || []).filter(
              (d) => assignment === "all" || assignment === d.id
            );
            const usage = await Promise.all(targets.map(async (d) => [usageRef(ctx.uid, d.id), (await t.get(usageRef(ctx.uid, d.id))).data() || {}]));
            for (const [, u] of usage) {
              const fresh = u.dailyTaskUsageDate === today;
              const count = fresh ? u.dailyTaskCount || 0 : 0;
              const unlocks = fresh ? u.dailyTaskAdUnlocks || 0 : 0;
              if (count >= 6 + unlocks) {
                D.fail("Watch a rewarded ad to add more tasks today, or upgrade to Premium.", 403);
              }
            }
            for (const [r2, u] of usage) {
              const fresh = u.dailyTaskUsageDate === today;
              t.set(r2, {
                ...u,
                dailyTaskUsageDate: today,
                dailyTaskCount: (fresh ? u.dailyTaskCount || 0 : 0) + 1,
                dailyTaskAdUnlocks: fresh ? u.dailyTaskAdUnlocks || 0 : 0
              });
            }
          } else {
            const qRef = ref(ctx.uid, "config", "usage");
            const u = quickUsageSnap.data() || {};
            const fresh = u.quickTaskUsageDate === today;
            const count = fresh ? u.quickTaskCount || 0 : 0;
            const unlocks = fresh ? u.quickTaskAdUnlocks || 0 : 0;
            if (count >= 2 + unlocks) {
              D.fail("Watch a rewarded ad to add more Quick Tasks today, or upgrade to Premium.", 403);
            }
            t.set(qRef, { ...u, quickTaskUsageDate: today, quickTaskCount: count + 1, quickTaskAdUnlocks: unlocks });
          }
          if (persist) t.set(sRef, { utcOffsetMinutes: offset }, { merge: true });
        }
        if (collection === "rewards" && !existing.exists && !entitled) {
          const customCount = rewardDocs.docs.filter((d) => !D.defaultRewardIds.includes(d.id)).length;
          if (customCount >= 5) D.fail("Upgrade to Premium to add more custom rewards.", 403);
        }
        if (collection === "tasks" && !entitled && value.scheduleDays !== void 0) {
          value.scheduleDays = [];
        }
        if (collection === "tasks" && !entitled && value.reminderHour !== void 0) {
          value.reminderHour = -1;
        }
        if (!existing.exists && collection === "children") {
          parentOnly(ctx);
          if (strictFamily) Object.assign(value, MIGRATION_MARKER);
          if (!/^\d{4}$/.test(value.pin || "") || value.pin === "0000") D.fail("Choose a four-digit PIN other than 0000.");
          Object.assign(value, {
            points: 0,
            level: 1,
            tasksCompleted: 0,
            todayTasks: 0,
            streak: 0,
            completedTaskIds: [],
            pendingTaskIds: [],
            weeklyPoints: D.seven([]),
            weeklyTasks: D.seven([])
          });
        }
        if (!existing.exists && collection === "quickTasks") value.status = "pending";
        t.set(r, value, { merge: true });
        for (const c of recipients?.docs || []) {
          const assignment = value.assignedTo || value.childId || "all";
          if (assignment !== "all" && assignment !== c.id) continue;
          const n = db.collection("parents/" + ctx.uid + "/notifications").doc();
          t.set(n, {
            id: n.id,
            audience: "child",
            childId: c.id,
            title: "Something new for you!",
            body: value.title || value.name,
            emoji: value.emoji || "\u2B50",
            category: collection === "rewards" ? "reward" : "activity",
            read: false,
            time: (/* @__PURE__ */ new Date()).toISOString()
          });
        }
      });
      return { ok: true };
    }
    __name(save, "save");
    async function mutation(ctx, op, data) {
      const now = nowDate();
      return db.runTransaction(async (t) => {
        const settingsRef = ref(ctx.uid, "config", "settings");
        const collections = {
          approveTask: "pendingApprovals",
          rejectTask: "pendingApprovals",
          approveReward: "rewardRedemptions",
          rejectReward: "rewardRedemptions",
          collectReward: "rewardDeliveries",
          startQuick: "quickTasks",
          completeQuick: "quickTasks",
          expireQuick: "quickTasks",
          approveQuick: "quickTasks",
          rejectQuick: "quickTasks",
          completeEvent: "events"
        };
        let childId = data.childId;
        let itemRef, item;
        if (collections[op]) itemRef = ref(ctx.uid, collections[op], D.id(data.id));
        const [settingsSnap, itemSnap] = await Promise.all([t.get(settingsRef), itemRef ? t.get(itemRef) : null]);
        const settings = settingsSnap.data() || {};
        const { offset: dayOffset, persist: persistOffset } = resolveOffset(settings, data);
        const today = D.day(now, dayOffset);
        const todayWeekday = ((/* @__PURE__ */ new Date(today + "T12:00:00Z")).getUTCDay() + 6) % 7 + 1;
        if (itemRef) {
          if (!itemSnap.exists) return { ok: true, changed: false };
          item = itemSnap.data();
          if (op !== "completeEvent") childId = item.childId;
        }
        ownChild(ctx, childId);
        const childRef = ref(ctx.uid, "children", childId);
        const completionRef = /* @__PURE__ */ __name((cId, taskId) => ref(ctx.uid, "completions", "cp_" + hash(cId + ":" + taskId + ":" + today).slice(0, 40)), "completionRef");
        const validId = /* @__PURE__ */ __name((v) => {
          try {
            return D.id(v);
          } catch (_) {
            return null;
          }
        }, "validId");
        const taskOp = op === "submitTask" || op === "undoTask";
        const prefetchTask = taskOp ? validId(data.taskId) : op === "approveTask" ? validId(item.taskId) : null;
        const jobs = { child: t.get(childRef), rewards: t.get(db.collection("parents/" + ctx.uid + "/rewards")) };
        if (prefetchTask) {
          jobs.task = t.get(ref(ctx.uid, "tasks", prefetchTask));
          if (taskOp) jobs.approvals = t.get(db.collection("parents/" + ctx.uid + "/pendingApprovals").where("childId", "==", childId).where("taskId", "==", prefetchTask));
          if (op !== "undoTask") jobs.completion = t.get(completionRef(childId, prefetchTask));
        }
        const jobNames = Object.keys(jobs), jobResults = await Promise.all(Object.values(jobs));
        const pre = Object.fromEntries(jobNames.map((k, i) => [k, jobResults[i]]));
        const child = exists(pre.child);
        let c = D.normalize(child, today);
        const rewards = pre.rewards;
        let points = 0, tasks = 0, message = "", refund = false, extra = {};
        let audience = ctx.parent ? "child" : "parent";
        const writes = [];
        const queueSet = /* @__PURE__ */ __name((r, v) => writes.push(() => t.set(r, v, { merge: true })), "queueSet");
        const queueDelete = /* @__PURE__ */ __name((r) => writes.push(() => t.delete(r)), "queueDelete");
        const queueSetFull = /* @__PURE__ */ __name((r, v) => writes.push(() => t.set(r, v)), "queueSetFull");
        const queueHistory = /* @__PURE__ */ __name((type, extra2) => {
          const id = db.collection("parents/" + ctx.uid + "/history").doc().id;
          writes.push(() => t.set(
            ref(ctx.uid, "history", id),
            { id, childId, type, date: today, createdAt: now.toISOString(), ...extra2 }
          ));
        }, "queueHistory");
        let category = "activity";
        if (persistOffset) {
          settings.utcOffsetMinutes = dayOffset;
          queueSet(settingsRef, { utcOffsetMinutes: dayOffset });
        }
        queueSet(ref(ctx.uid, "config", "childSettings"), pick(
          settings,
          ["requireApproval", "restrictGames", "utcOffsetMinutes"]
        ));
        if (["addPoints", "deductPoints", "resetPoints"].includes(op)) {
          parentOnly(ctx);
          points = op === "resetPoints" ? -(c.points || 0) : D.integer(data.points, 1, 1e5) * (op === "deductPoints" ? -1 : 1);
          message = "Your parent updated your stars.";
          queueHistory("pointsAdjusted", { points, reason: op });
        } else if (op === "awardGame") {
          const source = D.text(data.source, 100);
          if (settings.restrictGames === true && !source.startsWith("GK Quiz") && !source.startsWith("Maths")) D.fail("Your parent has restricted IQ games.", 403);
          const gameName = GAME_SOURCES.find((s) => source.startsWith(s));
          if (!gameName) D.fail("Unknown learning game.");
          const opRef = ref(ctx.uid, "operations", D.id(data.operationId));
          const gRef = usageRef(ctx.uid, childId), pRef = progressRef(ctx.uid, childId);
          const cap = gameStarCap(settings);
          const [opSnap, premiumSnap, usageSnap, progressSnap] = await Promise.all([
            t.get(opRef),
            t.get(ref(ctx.uid, "entitlements", "current")),
            t.get(gRef),
            t.get(pRef)
          ]);
          const u = usageSnap.data() || {};
          const earned = gameStarsEarned(u, today);
          const status = /* @__PURE__ */ __name((e, pg) => ({ games: { earned: e, cap, progress: cleanProgress(pg) } }), "status");
          if (opSnap.exists) {
            const prev = opSnap.data() || {};
            return { ok: true, changed: false, granted: prev.granted ?? prev.points ?? 0, ...status(earned, progressSnap.data()) };
          }
          const premiumDoc = premiumSnap.data();
          const entitledNow = premiumDoc?.status === "premium" && premiumDoc.validUntil > Date.now();
          let roundFields = {};
          if (!entitledNow) {
            const freshRounds = u.gameRoundUsageDate === today;
            const counts = freshRounds ? u.gameRoundCounts || {} : {};
            const unlocks = freshRounds ? u.gameRoundAdUnlocks || {} : {};
            const played = counts[gameName] || 0;
            const unlocked = unlocks[gameName] || 0;
            if (played >= 3 + unlocked) {
              D.fail("Watch a rewarded ad to play more rounds of this game today, or upgrade to Premium.", 403);
            }
            roundFields = {
              gameRoundUsageDate: today,
              gameRoundCounts: { ...counts, [gameName]: played + 1 },
              gameRoundAdUnlocks: unlocks
            };
          }
          const requested = D.integer(data.points, 1, 1e5);
          const clampedPoints = Math.min(requested, (data.v === 2 ? GAME_MAX_V2 : GAME_MAX_LEGACY)[gameName]);
          const granted = Math.min(clampedPoints, Math.max(0, cap - earned));
          points = granted;
          queueSetFull(gRef, { ...u, ...roundFields, gameStarsDate: today, gameStarsEarned: earned + granted });
          const progress = mergeProgress(progressSnap.data(), gameName, data);
          if (data.v === 2) queueSetFull(pRef, { ...progress, updatedAt: now.toISOString() });
          queueSet(opRef, {
            childId,
            createdAt: now.toISOString(),
            source,
            points: granted,
            requested,
            clamped: requested > clampedPoints,
            capped: granted < clampedPoints,
            granted
          });
          if (granted > 0) {
            message = c.name + " earned " + granted + " stars in " + source + ".";
            queueHistory("gameStars", { title: source, points: granted });
          }
          extra = { granted, ...status(earned + granted, progress) };
        } else if (op === "salah") {
          const completed = Array.isArray(data.completed) && data.completed.length === 5 && data.completed.every((v) => typeof v === "boolean") ? data.completed : null;
          if (!completed) D.fail("Invalid prayer progress.");
          c.salahDate = today;
          c.salahCompleted = completed;
          if (completed.every(Boolean) && c.salahAwardedDate !== today) {
            c.salahAwardedDate = today;
            points = 50;
            message = c.name + " completed the daily Salah tracker.";
          }
        } else if (op === "submitTask" || op === "undoTask") {
          const taskId = D.id(data.taskId);
          const task = exists(pre.task ?? await t.get(ref(ctx.uid, "tasks", taskId)));
          if (!applies(task, childId)) D.fail("This task is not assigned to you.", 403);
          const approvals = pre.approvals ?? await t.get(db.collection("parents/" + ctx.uid + "/pendingApprovals").where("childId", "==", childId).where("taskId", "==", taskId));
          if (op === "undoTask") {
            c.pendingTaskIds = c.pendingTaskIds.filter((id) => id !== taskId);
            for (const s of approvals.docs) queueDelete(s.ref);
          } else {
            if (task.scheduleDays?.length && !task.scheduleDays.includes(todayWeekday)) {
              D.fail("This task is not scheduled for today.");
            }
            if (c.completedTaskIds.includes(taskId) || approvals.size) return { ok: true, changed: false };
            const completionDoc = completionRef(childId, taskId);
            if ((pre.completion ?? await t.get(completionDoc)).exists) return { ok: true, changed: false };
            if (settings.requireApproval !== false) {
              c.pendingTaskIds = [.../* @__PURE__ */ new Set([...c.pendingTaskIds, taskId])];
              const id = "ap_" + hash(childId + ":" + taskId + ":" + today).slice(0, 32);
              queueSet(ref(ctx.uid, "pendingApprovals", id), {
                id,
                childId,
                taskId,
                taskTitle: task.title,
                taskEmoji: task.emoji,
                points: task.points,
                childName: c.name,
                childEmoji: c.emoji,
                submittedAt: now.toISOString()
              });
              message = c.name + " has a task ready for approval.";
            } else {
              c.completedTaskIds.push(taskId);
              points = task.points;
              tasks = 1;
              queueSetFull(completionDoc, { childId, taskId, day: today, points, createdAt: now.toISOString() });
              message = c.name + " completed " + task.title + ".";
              queueHistory("taskCompleted", { title: task.title, emoji: task.emoji, points });
            }
          }
          category = "task";
        } else if (op === "approveTask" || op === "rejectTask") {
          parentOnly(ctx);
          c.pendingTaskIds = c.pendingTaskIds.filter((id) => id !== item.taskId);
          if (op === "approveTask") {
            exists(pre.task ?? await t.get(ref(ctx.uid, "tasks", item.taskId)));
            const completionDoc = completionRef(childId, item.taskId);
            const alreadyDone = (pre.completion ?? await t.get(completionDoc)).exists;
            c.completedTaskIds = [.../* @__PURE__ */ new Set([...c.completedTaskIds, item.taskId])];
            if (!alreadyDone) {
              points = D.integer(item.points, 0, 500);
              tasks = 1;
              queueSetFull(completionDoc, { childId, taskId: item.taskId, day: today, points, createdAt: now.toISOString() });
              queueHistory(
                "taskCompleted",
                { title: item.taskTitle, emoji: item.taskEmoji, points }
              );
            }
          }
          queueDelete(itemRef);
          message = op === "approveTask" ? points ? "Task approved! You earned " + points + " stars." : "Task approved - it was already completed today." : "Try your task again.";
        } else if (op === "requestReward") {
          const rewardId = D.id(data.rewardId);
          const reward = exists(await t.get(ref(ctx.uid, "rewards", rewardId)));
          if (!applies(reward, childId)) D.fail("This reward is not assigned to you.", 403);
          const pending = await t.get(db.collection("parents/" + ctx.uid + "/rewardRedemptions").where("childId", "==", childId).where("rewardId", "==", rewardId));
          if (pending.size) D.fail("This reward is already awaiting approval.");
          const cost = D.integer(reward.pointsCost, 1, 1e5);
          if (c.points < cost) D.fail("You need more stars for this reward.");
          points = -cost;
          queueHistory("rewardSpent", { rewardName: reward.name, rewardEmoji: reward.emoji, points: -cost });
          const id = "rr_" + hash(childId + ":" + rewardId).slice(0, 32);
          queueSet(ref(ctx.uid, "rewardRedemptions", id), {
            id,
            childId,
            childName: c.name,
            childEmoji: c.emoji,
            rewardId,
            rewardName: reward.name,
            rewardEmoji: reward.emoji,
            pointsCost: cost,
            colorValue: reward.colorValue,
            requestedAt: now.toISOString(),
            photoData: reward.photoData || ""
          });
          message = c.name + " requested " + reward.name + ".";
          category = "reward";
        } else if (op === "approveReward" || op === "rejectReward") {
          parentOnly(ctx);
          if (op === "approveReward") {
            const id = "rd_" + data.id;
            queueSet(ref(ctx.uid, "rewardDeliveries", id), {
              id,
              childId,
              rewardName: item.rewardName,
              rewardEmoji: item.rewardEmoji,
              colorValue: item.colorValue,
              parentNote: D.text(data.note || "", 200),
              approvedAt: now.toISOString(),
              photoData: item.photoData || "",
              pointsCost: item.pointsCost || 0
            });
            message = "Your reward " + item.rewardName + " is ready to collect!";
          } else {
            points = item.pointsCost;
            refund = true;
            message = "Reward declined. Your stars have been returned.";
            queueHistory(
              "rewardRefund",
              { rewardName: item.rewardName, rewardEmoji: item.rewardEmoji, points: item.pointsCost }
            );
          }
          queueDelete(itemRef);
        } else if (op === "collectReward") {
          queueHistory(
            "rewardCollected",
            { rewardName: item.rewardName, rewardEmoji: item.rewardEmoji, pointsCost: item.pointsCost || 0 }
          );
          queueDelete(itemRef);
          message = c.name + " collected " + item.rewardName + ".";
        } else if (op.endsWith("Quick")) {
          const deadline = item.startedAt ? Date.parse(item.startedAt) + item.timeLimitMinutes * 6e4 : Infinity;
          if (op === "startQuick") {
            if (item.status !== "pending") return { ok: true, changed: false };
            queueSet(itemRef, { status: "active", startedAt: now.toISOString() });
          } else if (op === "completeQuick") {
            if (item.status !== "active") return { ok: true, changed: false };
            queueSet(itemRef, now.getTime() >= deadline ? { status: "expired" } : { status: "done", completedAt: now.toISOString() });
            if (now.getTime() < deadline) message = c.name + " finished a quick task. Please review it.";
            category = "task";
          } else if (op === "expireQuick") {
            if (item.status !== "active" || now.getTime() < deadline) return { ok: true, changed: false };
            queueSet(itemRef, { status: "expired" });
          } else {
            parentOnly(ctx);
            if (item.status !== "done") return { ok: true, changed: false };
            const approved = op === "approveQuick";
            queueSet(itemRef, { status: approved ? "approved" : "rejected" });
            if (approved) {
              points = item.rewardStars;
              tasks = 1;
              queueHistory("quickTaskCompleted", { title: item.title, points });
            }
            message = approved ? "Quick task approved! You earned " + points + " stars." : "Please try the quick task again.";
          }
        } else if (op === "completeEvent") {
          if (item.childId !== "all" && item.childId !== childId) D.fail("This event is not assigned to you.", 403);
          if (item.date > today) D.fail("This activity is scheduled for a later day.");
          const completed = item.completedBy || {};
          if (item.done || completed[childId]) return { ok: true, changed: false };
          queueSet(itemRef, {
            completedBy: { ...completed, [childId]: now.toISOString() },
            ...item.childId !== "all" ? { done: true } : {}
          });
          points = item.points || 0;
          tasks = 1;
          message = c.name + " completed " + item.title + ".";
          category = "task";
        } else if (op === "normalize") {
          const [usageSnap, progressSnap] = await Promise.all([
            t.get(usageRef(ctx.uid, childId)),
            t.get(progressRef(ctx.uid, childId))
          ]);
          extra = { games: {
            earned: gameStarsEarned(usageSnap.data(), today),
            cap: gameStarCap(settings),
            progress: cleanProgress(progressSnap.data())
          } };
        } else D.fail("Unsupported operation.");
        if (refund) {
          c.points = (c.points || 0) + D.integer(points, 1, 1e5);
          c.level = Math.floor(c.points / 100) + 1;
        } else {
          c = D.award(c, points, tasks, today);
        }
        const prior = new Set(c.unlockedRewardIds || []);
        c.unlockedRewardIds = rewards.docs.filter((s) => applies(s.data(), childId) && c.points >= s.data().pointsCost).map((s) => s.id);
        for (const id of c.unlockedRewardIds) {
          if (prior.has(id) || op === "normalize" || refund) continue;
          const reward = rewards.docs.find((s) => s.id === id).data();
          const n = db.collection("parents/" + ctx.uid + "/notifications").doc();
          queueSet(n, {
            id: n.id,
            audience: "child",
            childId,
            title: "New reward available!",
            body: "You have enough stars for " + reward.name + ".",
            emoji: "\u2B50",
            read: false,
            time: now.toISOString(),
            category: "reward"
          });
        }
        queueSet(childRef, pick(c, [
          "points",
          "level",
          "tasksCompleted",
          "todayTasks",
          "statsDate",
          "statsWeek",
          "legacyWeeklyPoints",
          "legacyWeeklyTasks",
          "weeklyPoints",
          "weeklyTasks",
          "streak",
          "lastActiveDate",
          "taskDate",
          "completedTaskIds",
          "pendingTaskIds",
          "unlockedRewardIds",
          "salahDate",
          "salahCompleted",
          "salahAwardedDate"
        ]));
        if (message) {
          const n = db.collection("parents/" + ctx.uid + "/notifications").doc();
          queueSet(n, {
            id: n.id,
            audience,
            childId,
            title: audience === "parent" ? "Family update" : "Great effort!",
            body: message,
            emoji: "\u2B50",
            read: false,
            time: now.toISOString(),
            category
          });
        }
        for (const write of writes) write();
        return { ok: true, changed: true, ...extra };
      });
    }
    __name(mutation, "mutation");
    async function saveSettings(ctx, data) {
      parentOnly(ctx);
      const gameTimeFields = [
        "dailyGameMinutes",
        "weekendGameMinutes",
        "playStartMinute",
        "gameStarCap",
        "playEndMinute",
        "weekendPlayStartMinute",
        "weekendPlayEndMinute",
        "perGameMinutes",
        "perChildGameMinutes"
      ];
      const s = pick(data.value || {}, [
        "requireApproval",
        "notifyTaskDone",
        "notifyRewardReq",
        "notifyStreak",
        "restrictGames",
        ...gameTimeFields,
        "reminderHour"
      ]);
      const idPattern = /^[A-Za-z0-9_-]{1,160}$/;
      const minuteField = /* @__PURE__ */ __name((v) => Number.isInteger(v) && v >= 0 && v <= 1440, "minuteField");
      const dayMinuteField = /* @__PURE__ */ __name((v) => Number.isInteger(v) && v >= -1 && v <= 1440, "dayMinuteField");
      const clockMinuteField = /* @__PURE__ */ __name((v) => Number.isInteger(v) && v >= -1 && v <= 1439, "clockMinuteField");
      const hourField = /* @__PURE__ */ __name((v) => Number.isInteger(v) && v >= -1 && v <= 23, "hourField");
      const minuteMap = /* @__PURE__ */ __name((v) => v && typeof v === "object" && !Array.isArray(v) && Object.keys(v).length <= 50 && Object.entries(v).every(([k, n]) => idPattern.test(k) && minuteField(n)), "minuteMap");
      for (const [k, v] of Object.entries(s)) {
        if (k === "dailyGameMinutes") {
          if (!minuteField(v)) D.fail("Invalid setting.");
        } else if (k === "gameStarCap") {
          if (!(Number.isInteger(v) && v >= GAME_STAR_CAP_MIN && v <= GAME_STAR_CAP_MAX)) D.fail("Invalid setting.");
        } else if (k === "weekendGameMinutes") {
          if (!dayMinuteField(v)) D.fail("Invalid setting.");
        } else if (["playStartMinute", "playEndMinute", "weekendPlayStartMinute", "weekendPlayEndMinute"].includes(k)) {
          if (!clockMinuteField(v)) D.fail("Invalid setting.");
        } else if (["perGameMinutes", "perChildGameMinutes"].includes(k)) {
          if (!minuteMap(v)) D.fail("Invalid setting.");
        } else if (k === "reminderHour") {
          if (!hourField(v)) D.fail("Invalid reminder time.");
        } else if (typeof v !== "boolean") D.fail("Invalid setting.");
      }
      const premiumOnlyFields = [
        "weekendGameMinutes",
        "playStartMinute",
        "playEndMinute",
        "weekendPlayStartMinute",
        "weekendPlayEndMinute",
        "perGameMinutes",
        "perChildGameMinutes",
        "reminderHour"
      ];
      const premium = (await ref(ctx.uid, "entitlements", "current").get()).data();
      const entitled = premium?.status === "premium" && premium.validUntil > Date.now();
      if (!entitled) for (const k of premiumOnlyFields) delete s[k];
      const batch = db.batch();
      batch.set(ref(ctx.uid, "config", "settings"), s, { merge: true });
      batch.set(
        ref(ctx.uid, "config", "childSettings"),
        pick(s, ["requireApproval", "restrictGames", ...gameTimeFields]),
        { merge: true }
      );
      await batch.commit();
      return { ok: true };
    }
    __name(saveSettings, "saveSettings");
    exports2.starKidsApi = onRequest({ region: "us-central1", timeoutSeconds: 60, maxInstances: 20 }, async (req, res) => {
      try {
        if (req.method !== "POST") D.fail("POST required.", 405);
        const token = /^Bearer (.+)$/.exec(req.headers.authorization || "")?.[1];
        if (!token) D.fail("Please sign in again.", 401);
        const auth = await getAuth().verifyIdToken(token, true);
        const { operation: op, data = {} } = req.body || {};
        let result;
        if (op === "familyLookup" || op === "joinFamily") {
          result = await enrollment(auth, op, data, req.ip || "unknown");
        } else {
          const ctx = await context(auth, data.familyUid);
          if (op === "ensureFamilyCode") result = await ensureCode(ctx);
          else if (op === "delete") result = await deleteItem(ctx, data);
          else if (op === "bootstrap") result = await bootstrap(ctx, data);
          else if (op === "verifySubscription" || op === "refreshEntitlement") result = await entitlement(ctx, data);
          else if (op === "save") result = await save(ctx, data);
          else if (op === "requestAdUnlock") result = await requestAdUnlock(ctx, auth.uid, data);
          else if (op === "claimAdUnlock") result = await claimAdUnlock(ctx, auth.uid, data);
          else if (op === "saveSettings") result = await saveSettings(ctx, data);
          else {
            await rateLimit("mutation:" + auth.uid, 180, 6e4);
            result = await mutation(ctx, op, data);
          }
        }
        res.status(200).json(result);
      } catch (error) {
        console.error("StarKids operation failed", { operation: req.body?.operation, code: error.code, message: error.message });
        res.status(error.status || 503).json({ message: error.status ? error.message : "The service could not complete this request. Please try again." });
      }
    });
    exports2.admobSsv = onRequest({ region: "us-central1", timeoutSeconds: 30, maxInstances: 10 }, async (req, res) => {
      try {
        if (req.method !== "GET") return res.status(405).end();
        const raw = req.url.includes("?") ? req.url.slice(req.url.indexOf("?") + 1) : "";
        const keyId = SSV.splitSignedQuery(raw)?.keyId;
        if (!keyId) return res.status(400).end();
        let keys = await SSV.loadKeys();
        if (!keys[keyId]) keys = await SSV.loadKeys(true);
        const params = SSV.verifySignedQuery(raw, keys);
        if (!params) return res.status(403).end();
        const outcome = await recordVerifiedReward(params);
        console.log("AdMob SSV", { outcome });
        res.status(200).json({ ok: true });
      } catch (error) {
        console.error("AdMob SSV failed", error.message);
        res.status(503).end();
      }
    });
    var messagingOverride = null;
    var messaging = /* @__PURE__ */ __name(() => messagingOverride ? messagingOverride() : getMessaging(), "messaging");
    var FCM_TOKEN = /^[A-Za-z0-9_:.\-]{20,4096}$/;
    var FCM_INVALID = ["messaging/registration-token-not-registered", "messaging/invalid-registration-token"];
    async function deliverLegacyUpdatePush(uid, n, notificationId, eventId = "", atMs = Date.now()) {
      if (n.category !== "update" || n.audience !== "parent") return { sent: 0, skipped: "not-a-parent-update" };
      const docs = (await db.collection("parents/" + uid + "/deviceTokens").get()).docs;
      const v21 = new Set(docs.map((d) => d.data()).filter((d) => !MIG.isLegacyToken(d)).map((d) => d.token));
      const targets = /* @__PURE__ */ new Map();
      for (const snap of docs) {
        const d = snap.data();
        if (!MIG.isLegacyToken(d) || d.role !== "parent" || typeof d.token !== "string" || !FCM_TOKEN.test(d.token)) continue;
        if (v21.has(d.token)) continue;
        if (atMs - snap.updateTime.toMillis() > MIG.POLICY.dormantDays * MIG.DAY) continue;
        targets.set(d.token, [...targets.get(d.token) || [], snap.ref]);
      }
      if (!targets.size) return { sent: 0, skipped: "no-eligible-tokens" };
      const dedupe = db.doc("_pushDedupe/" + uid + "_" + notificationId);
      const gate = await db.runTransaction(async (t) => {
        const [seen, m] = await Promise.all([t.get(dedupe), t.get(migRef(uid))]);
        const state = m.data() || {};
        if (seen.exists) return "duplicate";
        if (state.strict === true) return "family-strict";
        if ((state.legacyPushCount || 0) >= MIG.POLICY.maxReminders) return "capped";
        if (state.legacyPushAt && atMs - state.legacyPushAt < MIG.POLICY.reminderEveryDays * MIG.DAY) return "rate-limited";
        t.create(dedupe, { uid, notificationId, eventId, at: atMs, expireAt: new Date(atMs + 90 * MIG.DAY), tokens: targets.size });
        t.set(migRef(uid), { legacyPushAt: atMs, legacyPushCount: (state.legacyPushCount || 0) + 1 }, { merge: true });
        return "go";
      });
      if (gate !== "go") return { sent: 0, skipped: gate };
      const all = [...targets.keys()];
      let sent = 0, pruned = 0;
      for (let i = 0; i < all.length; i += 500) {
        const tokens = all.slice(i, i + 500);
        const result = await messaging().sendEachForMulticast({
          tokens,
          notification: { title: n.title, body: n.body },
          android: { notification: { channelId: "starkids_default" } }
        });
        for (const [j, r] of result.responses.entries()) {
          if (r.success) sent++;
          else if (FCM_INVALID.includes(r.error?.code)) {
            for (const refToDelete of targets.get(tokens[j])) {
              await refToDelete.delete();
              pruned++;
            }
          }
        }
      }
      return { sent, pruned };
    }
    __name(deliverLegacyUpdatePush, "deliverLegacyUpdatePush");
    exports2.deliverNotification = onDocumentCreated("parents/{uid}/notifications/{id}", async (event) => {
      const n = event.data?.data();
      if (!n) return;
      if (MIG.isLegacyNotification(n)) {
        try {
          await recordLegacySignal(event.params.uid, "notification");
        } catch (e) {
          console.error("Legacy signal failed", e.message);
        }
      }
      if (n.category === "update") {
        try {
          console.log("Legacy update push", await deliverLegacyUpdatePush(event.params.uid, n, event.params.id, event.id));
        } catch (e) {
          console.error("Legacy update push failed", e.message);
        }
        return;
      }
      if (n.audience === "parent") {
        const settings = (await ref(event.params.uid, "config", "settings").get()).data() || {};
        if (n.category === "task" && settings.notifyTaskDone === false || n.category === "reward" && settings.notifyRewardReq === false || n.category === "streak" && settings.notifyStreak !== true) return;
      }
      const query = db.collection("parents/" + event.params.uid + "/deviceTokens").where("role", "==", n.audience);
      const snapshots = (await query.get()).docs;
      const valid = [], childDevices = [];
      for (const snap of snapshots) {
        const d = snap.data();
        if (!d.ownerUid || typeof d.token !== "string") continue;
        if (n.audience === "parent") {
          if (d.ownerUid !== event.params.uid) continue;
          valid.push({ ref: snap.ref, token: d.token });
        } else {
          if (n.childId && d.childId !== n.childId) continue;
          childDevices.push({ snap, d });
        }
      }
      if (childDevices.length) {
        const owners = [...new Set(childDevices.map((c) => c.d.ownerUid))];
        const memberships = await db.getAll(...owners.map((o) => ref(event.params.uid, "members", o)));
        const byOwner = new Map(owners.map((o, i) => [o, memberships[i].data()]));
        for (const { snap, d } of childDevices) {
          const membership = byOwner.get(d.ownerUid);
          if (!membership?.verified || membership.childId !== d.childId) continue;
          valid.push({ ref: snap.ref, token: d.token });
        }
      }
      const unique = [...new Set(valid.map((d) => d.token))];
      for (let i = 0; i < unique.length; i += 500) {
        const tokens = unique.slice(i, i + 500);
        const result = await messaging().sendEachForMulticast({
          tokens,
          notification: { title: n.title, body: n.body },
          android: { notification: { channelId: "starkids_default" } }
        });
        const invalid = new Set(result.responses.flatMap((r, j) => ["messaging/registration-token-not-registered", "messaging/invalid-registration-token"].includes(r.error?.code) ? [tokens[j]] : []));
        await Promise.all(valid.filter((d) => invalid.has(d.token)).map((d) => d.ref.delete()));
      }
    });
    exports2.trackLegacyChildWrites = onDocumentWritten("parents/{uid}/children/{id}", async (event) => {
      if (MIG.detectChildLegacyWrite(event.data?.before?.data(), event.data?.after?.data())) {
        await recordLegacySignal(event.params.uid, "child-write");
      }
    });
    exports2.trackLegacyTokens = onDocumentWritten("parents/{uid}/deviceTokens/{id}", async (event) => {
      if (MIG.isLegacyToken(event.data?.after?.data())) await recordLegacySignal(event.params.uid, "token");
    });
    async function refreshFamilyEntitlement(uid) {
      try {
        await entitlement({ uid, parent: true }, {});
        return { ok: true };
      } catch (error) {
        console.error("Entitlement refresh failed", { uid, message: error.message });
        return { ok: false, message: error.message };
      }
    }
    __name(refreshFamilyEntitlement, "refreshFamilyEntitlement");
    exports2.refreshSubscriptions = onSchedule("every 6 hours", async () => {
      const snapshots = await db.collectionGroup("entitlements").get();
      for (const s of snapshots.docs) {
        const uid = s.ref.parent.parent?.id;
        if (!uid) continue;
        await refreshFamilyEntitlement(uid);
      }
    });
    async function ensureCode(ctx) {
      parentOnly(ctx);
      const found = await db.collection("familyCodes").where("uid", "==", ctx.uid).limit(1).get();
      if (found.size) return { code: found.docs[0].id };
      for (let attempt = 0; attempt < 10; attempt++) {
        const alphabet = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
        const code = Array.from(crypto2.randomBytes(6), (b) => alphabet[b % alphabet.length]).join("");
        const created = await db.runTransaction(async (t) => {
          const r = db.doc("familyCodes/" + code);
          if ((await t.get(r)).exists) return false;
          t.create(r, { uid: ctx.uid });
          return true;
        });
        if (created) return { code };
      }
      D.fail("Could not create a family code. Please retry.", 503);
    }
    __name(ensureCode, "ensureCode");
    async function deleteItem(ctx, data) {
      parentOnly(ctx);
      const collection = data.collection;
      if (!["children", "tasks", "rewards", "events", "quickTasks"].includes(collection)) D.fail("Invalid collection.");
      const id = D.id(data.id);
      await db.runTransaction(async (t) => {
        const target = ref(ctx.uid, collection, id);
        const targetSnap = await t.get(target);
        if (!targetSnap.exists) return;
        let approvals, children, members;
        if (collection === "tasks" || collection === "children") {
          approvals = await t.get(db.collection("parents/" + ctx.uid + "/pendingApprovals").where(collection === "tasks" ? "taskId" : "childId", "==", id));
          if (collection === "tasks") children = await t.get(db.collection("parents/" + ctx.uid + "/children"));
        }
        if (collection === "children") members = await t.get(
          db.collection("parents/" + ctx.uid + "/members").where("childId", "==", id)
        );
        if (collection === "children" || collection === "rewards") {
          const pending = await t.get(db.collection("parents/" + ctx.uid + "/rewardRedemptions").where(collection === "children" ? "childId" : "rewardId", "==", id).limit(1));
          if (pending.size) D.fail("Resolve pending reward requests before deleting this item.");
        }
        for (const c of children?.docs || []) {
          const d = c.data();
          t.update(c.ref, {
            completedTaskIds: (d.completedTaskIds || []).filter((x) => x !== id),
            pendingTaskIds: (d.pendingTaskIds || []).filter((x) => x !== id)
          });
        }
        if (collection === "children") t.delete(usageRef(ctx.uid, id));
        for (const a of approvals?.docs || []) t.delete(a.ref);
        for (const m of members?.docs || []) t.delete(m.ref);
        t.delete(target);
      });
      return { ok: true };
    }
    __name(deleteItem, "deleteItem");
    async function isEntitled(uid) {
      const premium = (await ref(uid, "entitlements", "current").get()).data();
      return premium?.status === "premium" && premium.validUntil > Date.now();
    }
    __name(isEntitled, "isEntitled");
    async function remindStreakFamily(snap, now) {
      if (snap.id !== "settings" || snap.ref.parent.parent?.parent.id !== "parents") return;
      const uid = snap.ref.parent.parent.id;
      const data = snap.data();
      const offset = data.utcOffsetMinutes || 0;
      const local = new Date(now.getTime() + offset * 6e4);
      let hour = 18;
      if (Number.isInteger(data.reminderHour) && data.reminderHour >= 0 && await isEntitled(uid)) {
        hour = data.reminderHour;
      }
      if (local.getUTCHours() !== hour) return;
      const today = D.day(now, offset);
      const yesterday = D.day(new Date(now.getTime() - 864e5), offset);
      const children = await db.collection("parents/" + uid + "/children").get();
      for (const child of children.docs) {
        const c = child.data();
        if (!(c.streak > 0) || c.lastActiveDate !== yesterday) continue;
        const id = "streak_" + child.id + "_" + today;
        try {
          await ref(uid, "notifications", id).create({
            id,
            childId: child.id,
            audience: "parent",
            title: "Keep the learning streak going",
            body: c.name + " has not earned stars today.",
            emoji: "\u2B50",
            read: false,
            time: now.toISOString(),
            category: "streak"
          });
        } catch (e) {
          if (e.code !== 6) throw e;
        }
      }
    }
    __name(remindStreakFamily, "remindStreakFamily");
    async function remindTaskReminder(snap, now) {
      const uid = snap.ref.parent.parent?.id;
      if (!uid || snap.ref.parent.parent?.parent?.id !== "parents") return;
      const task = snap.data();
      const settingsData = (await ref(uid, "config", "settings").get()).data() || {};
      const offset = settingsData.utcOffsetMinutes || 0;
      const local = new Date(now.getTime() + offset * 6e4);
      if (local.getUTCHours() !== task.reminderHour) return;
      if (!await isEntitled(uid)) return;
      const today = D.day(now, offset);
      if (task.scheduleDays?.length) {
        const weekday = ((/* @__PURE__ */ new Date(today + "T12:00:00Z")).getUTCDay() + 6) % 7 + 1;
        if (!task.scheduleDays.includes(weekday)) return;
      }
      const children = await db.collection("parents/" + uid + "/children").get();
      for (const child of children.docs) {
        if (!applies(task, child.id)) continue;
        const c = child.data();
        if ((c.completedTaskIds || []).includes(task.id)) continue;
        const id = "taskreminder_" + task.id + "_" + child.id + "_" + today;
        try {
          await ref(uid, "notifications", id).create({
            id,
            childId: child.id,
            audience: "parent",
            title: "Task reminder",
            body: c.name + " still needs to do: " + task.title + ".",
            emoji: task.emoji || "\u23F0",
            read: false,
            time: now.toISOString(),
            category: "task"
          });
        } catch (e) {
          if (e.code !== 6) throw e;
        }
      }
    }
    __name(remindTaskReminder, "remindTaskReminder");
    exports2.remindStreaks = onSchedule("every 60 minutes", async () => {
      const now = /* @__PURE__ */ new Date();
      const settings = await db.collectionGroup("config").where("notifyStreak", "==", true).get();
      for (const snap of settings.docs) await remindStreakFamily(snap, now);
      const taskSnaps = await db.collectionGroup("tasks").where("reminderHour", ">=", 0).get();
      for (const snap of taskSnaps.docs) await remindTaskReminder(snap, now);
    });
    exports2.__jobs = { refreshFamilyEntitlement, remindStreakFamily, remindTaskReminder };
    if (process.env.FIRESTORE_EMULATOR_HOST && !process.env.FUNCTIONS_EMULATOR) {
      exports2.__test = {
        mutation,
        save,
        bootstrap,
        saveSettings,
        activateFamily,
        recordLegacySignal,
        noteV21Parent,
        collectMigrationFacts,
        deliverLegacyUpdatePush,
        setMessaging: /* @__PURE__ */ __name((f) => {
          messagingOverride = f;
        }, "setMessaging"),
        migrationSweep,
        migrationSweepPage,
        sendUpdateReminders,
        context,
        enrollment,
        deleteItem,
        entitlement,
        db,
        requestAdUnlock,
        claimAdUnlock,
        recordVerifiedReward,
        setClock: /* @__PURE__ */ __name((f) => {
          clockOverride = f;
        }, "setClock")
      };
    }
  }
});

// src/http.cjs
var require_http = __commonJS({
  "src/http.cjs"(exports2, module2) {
    "use strict";
    var MAX_BODY_CHARS = 12e5;
    var json2 = /* @__PURE__ */ __name((status, body) => new Response(JSON.stringify(body), {
      status,
      headers: { "content-type": "application/json", "cache-control": "no-store" }
    }), "json");
    async function runHandler2(handler, request, { ip } = {}) {
      const headers = {};
      request.headers.forEach((v, k) => {
        headers[k.toLowerCase()] = v;
      });
      const raw = request.url;
      const q = raw.indexOf("?");
      const path = new URL(raw).pathname;
      const rawSearch = q < 0 ? "" : raw.slice(q);
      let body = {};
      if (request.method !== "GET" && request.method !== "HEAD") {
        const text = await request.text();
        if (text.length > MAX_BODY_CHARS) return json2(413, { message: "Request too large." });
        if (text && /json/i.test(headers["content-type"] || "")) {
          try {
            body = JSON.parse(text);
          } catch (_) {
            return json2(400, { message: "Invalid request." });
          }
        }
      }
      const req = {
        method: request.method,
        headers,
        body,
        url: path + rawSearch,
        originalUrl: path + rawSearch,
        query: Object.fromEntries(new URL(raw).searchParams),
        ip: headers["cf-connecting-ip"] || ip || "unknown"
      };
      let status = 200, payload = "", finished = false;
      const res = {
        status(n) {
          status = n;
          return res;
        },
        json(o) {
          payload = JSON.stringify(o);
          finished = true;
          return res;
        },
        send(s) {
          payload = typeof s === "string" ? s : JSON.stringify(s);
          finished = true;
          return res;
        },
        end(s) {
          if (s !== void 0) payload = String(s);
          finished = true;
          return res;
        },
        set() {
          return res;
        },
        setHeader() {
          return res;
        }
      };
      await handler(req, res);
      if (!finished) return json2(500, { message: "No response." });
      return new Response(payload, { status, headers: { "content-type": "application/json", "cache-control": "no-store" } });
    }
    __name(runHandler2, "runHandler");
    module2.exports = { runHandler: runHandler2, json: json2 };
  }
});

// src/push.cjs
var require_push = __commonJS({
  "src/push.cjs"(exports2, module2) {
    "use strict";
    var runtime2 = require_runtime();
    var MAX_PER_REQUEST = 8;
    var MIN_BUDGET = 8;
    var TTL_DAYS = 90;
    async function flushPushes2(core2, store, { now = Date.now } = {}) {
      const results = [];
      const seen = /* @__PURE__ */ new Set();
      const notes = store.notes.filter((n) => {
        const k = n.uid + "/" + n.id;
        if (seen.has(k)) return false;
        seen.add(k);
        return true;
      });
      const db = runtime2.firestore();
      for (const [i, n] of notes.entries()) {
        if (i >= MAX_PER_REQUEST) {
          results.push({ id: n.id, skipped: "too-many" });
          continue;
        }
        if (runtime2.remaining() < MIN_BUDGET) {
          results.push({ id: n.id, skipped: "budget" });
          continue;
        }
        const key = "_pushDedupe/" + n.uid + "_" + n.id;
        const ownGate = n.data && n.data.category === "update";
        if (!ownGate) try {
          await db.doc(key).create({ uid: n.uid, notificationId: n.id, at: now(), expireAt: new Date(now() + TTL_DAYS * 864e5), status: "sending" });
        } catch (e) {
          results.push({ id: n.id, skipped: e && e.code === 6 ? "duplicate" : "dedupe-unavailable" });
          continue;
        }
        try {
          await core2.deliverNotification.run({ params: { uid: n.uid, id: n.id }, id: "inline-" + n.id, data: { data: /* @__PURE__ */ __name(() => n.data, "data") } });
          results.push({ id: n.id, sent: true });
        } catch (e) {
          console.error("Inline push failed", { id: n.id, message: e && e.message });
          if (!ownGate) await db.doc(key).update({ status: "failed", error: String(e && (e.code || e.name) || "error").slice(0, 60) }).catch(() => {
          });
          results.push({ id: n.id, failed: true });
        }
      }
      return results;
    }
    __name(flushPushes2, "flushPushes");
    module2.exports = { flushPushes: flushPushes2, MAX_PER_REQUEST, MIN_BUDGET };
  }
});

// src/cron.cjs
var require_cron = __commonJS({
  "src/cron.cjs"(exports2, module2) {
    "use strict";
    var runtime2 = require_runtime();
    var STATE = "_system/cron";
    var SUBS_EVERY_MS = 6 * 36e5;
    var SUBS_STALE_MS = 12 * 36e5;
    var LEASE_MS = 55e3;
    var PAGE = 25;
    var ITEM_BUDGET = 8;
    var hourKey = /* @__PURE__ */ __name((ms) => new Date(ms).toISOString().slice(0, 13), "hourKey");
    var hourStart = /* @__PURE__ */ __name((key) => Date.parse(key + ":00:00.000Z"), "hourStart");
    async function acquire(db, now) {
      return db.runTransaction(async (t) => {
        const state = (await t.get(db.doc(STATE))).data() || {};
        if (state.lockUntil && state.lockUntil > now) return { busy: true };
        const subs = state.subs, streaks = state.streaks, key = hourKey(now);
        const streakWork = !streaks || streaks.cycle !== key || !streaks.done;
        const subsWork = !subs || !subs.done || now - subs.cycleStart >= SUBS_EVERY_MS;
        if (!streakWork && !subsWork) return { idle: true, state };
        t.set(db.doc(STATE), { lockUntil: now + LEASE_MS, lockedAt: now }, { merge: true });
        return { state, streakWork, subsWork };
      });
    }
    __name(acquire, "acquire");
    async function subscriptionSlice(core2, db, state, now, log) {
      let cur = state.subs;
      if (!cur || cur.done && now - cur.cycleStart >= SUBS_EVERY_MS || now - cur.cycleStart > SUBS_STALE_MS) {
        cur = { cycleStart: now, cursor: null, done: false, processed: 0, failed: 0 };
      }
      if (cur.done) return { cur, did: false };
      let q = db.collectionGroup("entitlements").orderBy("__name__");
      if (cur.cursor) q = q.startAfter(cur.cursor);
      const page = await q.limit(PAGE).get();
      let stopped = false;
      for (const doc of page.docs) {
        if (runtime2.remaining() < ITEM_BUDGET) {
          stopped = true;
          break;
        }
        const uid = doc.ref.parent.parent && doc.ref.parent.parent.id;
        if (uid && doc.id === "current" && doc.ref.parent.parent.parent.id === "parents") {
          const r = await core2.__jobs.refreshFamilyEntitlement(uid);
          if (!r.ok) cur.failed++;
        }
        cur.cursor = doc.ref.path;
        cur.processed++;
      }
      if (!stopped && page.size < PAGE) {
        cur.done = true;
        cur.finishedAt = now;
      }
      log && log("subscriptions slice", { processed: cur.processed, failed: cur.failed, done: cur.done });
      return { cur, did: true };
    }
    __name(subscriptionSlice, "subscriptionSlice");
    async function streakSlice(core2, db, state, now, log) {
      const key = hourKey(now);
      let cur = state.streaks;
      if (!cur || cur.cycle !== key) cur = { cycle: key, phase: "settings", cursor: null, done: false, processed: 0 };
      if (cur.done) return { cur, did: false };
      const at = new Date(hourStart(cur.cycle));
      if (cur.phase === "settings") {
        let q = db.collectionGroup("config").where("notifyStreak", "==", true).orderBy("__name__");
        if (cur.cursor) q = q.startAfter(cur.cursor);
        const page = await q.limit(PAGE).get();
        let stopped = false;
        for (const doc of page.docs) {
          if (runtime2.remaining() < ITEM_BUDGET) {
            stopped = true;
            break;
          }
          await core2.__jobs.remindStreakFamily(doc, at);
          cur.cursor = doc.ref.path;
          cur.processed++;
        }
        if (!stopped && page.size < PAGE) {
          cur.phase = "tasks";
          cur.cursor = null;
          cur.cursorHour = null;
        }
      } else {
        let q = db.collectionGroup("tasks").where("reminderHour", ">=", 0).orderBy("reminderHour").orderBy("__name__");
        if (cur.cursor) q = q.startAfter(cur.cursorHour, cur.cursor);
        const page = await q.limit(PAGE).get();
        let stopped = false;
        for (const doc of page.docs) {
          if (runtime2.remaining() < ITEM_BUDGET) {
            stopped = true;
            break;
          }
          await core2.__jobs.remindTaskReminder(doc, at);
          cur.cursor = doc.ref.path;
          cur.cursorHour = doc.data().reminderHour;
          cur.processed++;
        }
        if (!stopped && page.size < PAGE) {
          cur.done = true;
          cur.finishedAt = now;
        }
      }
      log && log("streak slice", { phase: cur.phase, processed: cur.processed, done: cur.done });
      return { cur, did: true };
    }
    __name(streakSlice, "streakSlice");
    async function tick(core2, { now = Date.now(), log = /* @__PURE__ */ __name(() => {
    }, "log") } = {}) {
      const db = runtime2.firestore();
      const lease = await acquire(db, now);
      if (lease.busy) return { skipped: "busy" };
      if (lease.idle) return { skipped: "idle" };
      const state = lease.state;
      const patch = { lockUntil: 0 };
      let job = null;
      try {
        if (lease.streakWork) {
          const r = await streakSlice(core2, db, state, now, log);
          if (r.did) {
            patch.streaks = r.cur;
            job = "streaks";
          }
        }
        if (!job && lease.subsWork) {
          const r = await subscriptionSlice(core2, db, state, now, log);
          if (r.did) {
            patch.subs = r.cur;
            job = "subscriptions";
          }
        }
      } finally {
        await db.doc(STATE).set({ ...state, ...patch, lastTickAt: now, lastJob: job }).catch((e) => log("state write failed", e && e.message));
      }
      return { job, subrequests: runtime2.SUBREQUEST_LIMIT - runtime2.remaining(), state: patch };
    }
    __name(tick, "tick");
    module2.exports = { tick, STATE, SUBS_EVERY_MS, PAGE, hourKey };
  }
});

// src/push-queue.cjs
var require_push_queue = __commonJS({
  "src/push-queue.cjs"(exports2, module2) {
    "use strict";
    var crypto2 = require("node:crypto");
    var RECORDS = "_pushQueue";
    var LEASE_MS = 6e4;
    var PERMANENT = /* @__PURE__ */ new Set(["messaging/registration-token-not-registered", "messaging/invalid-registration-token", "messaging/emulator-disabled", "messaging/simulation-blocked", "messaging/synthetic-token-rejected"]);
    var hash = /* @__PURE__ */ __name((s) => crypto2.createHash("sha256").update(String(s)).digest("base64url").slice(0, 16), "hash");
    var short = /* @__PURE__ */ __name((s) => hash(s).slice(0, 8), "short");
    var MAX_BATCH = 100;
    function queueEnabled(env2) {
      return !!(env2 && env2.PUSH_QUEUE_ENABLED === "true" && env2.PUSH_QUEUE && typeof env2.PUSH_QUEUE.sendBatch === "function");
    }
    __name(queueEnabled, "queueEnabled");
    async function enqueue(queue, notes) {
      const seen = /* @__PURE__ */ new Set(), msgs = [];
      for (const n of notes) {
        const k = n.uid + "/" + n.id;
        if (!seen.has(k)) {
          seen.add(k);
          msgs.push({ body: { v: 1, uid: n.uid, id: n.id } });
        }
      }
      for (let i = 0; i < msgs.length; i += MAX_BATCH) await queue.sendBatch(msgs.slice(i, i + MAX_BATCH));
      return msgs.length;
    }
    __name(enqueue, "enqueue");
    function enqueueFailed(e, notes, origin, log = console.error) {
      log("push enqueue failed", JSON.stringify({
        origin,
        notifications: notes.length,
        families: [...new Set(notes.map((n) => short(n.uid)))],
        error: String(e && (e.name || e.code) || "error").slice(0, 40),
        detail: String(e && e.message || "").replace(/[A-Za-z0-9_-]{20,}/g, "<id>").slice(0, 120),
        effect: "in-app notifications were committed; no push will be sent for them"
      }));
    }
    __name(enqueueFailed, "enqueueFailed");
    function createSession({ alreadySent, chunk, attempt = 1 }) {
      const skip = new Set(alreadySent), delivered = [], transient = [];
      let budget = chunk, deferred = false;
      return {
        delivered,
        transient,
        attempt,
        get deferred() {
          return deferred;
        },
        async send(token, doSend) {
          const h = hash(token);
          if (skip.has(h)) return { success: true };
          if (budget <= 0) {
            deferred = true;
            return { success: false, error: { code: "messaging/deferred" } };
          }
          budget--;
          let r;
          try {
            r = await doSend();
          } catch (_) {
            r = { success: false, error: { code: "messaging/internal-error" } };
          }
          if (r.success) {
            delivered.push(h);
            skip.add(h);
          } else if (!PERMANENT.has(r.error && r.error.code)) transient.push(h);
          return r;
        }
      };
    }
    __name(createSession, "createSession");
    async function consume(message, deps) {
      const { core: core2, runtime: runtime2, db, queue, chunk = 4, retryDelaySeconds = 30, now = Date.now, log = console.log } = deps;
      const { uid, id } = message.body || {};
      if (typeof uid !== "string" || typeof id !== "string" || !uid || !id || uid.includes("/") || id.includes("/")) {
        message.ack();
        return "invalid";
      }
      const tag = { family: short(uid), notification: short(id), attempt: message.attempts };
      const ref = db.doc(RECORDS + "/" + uid + "_" + id);
      let claim;
      try {
        claim = await db.runTransaction(async (t) => {
          const s = await t.get(ref), d = s.exists ? s.data() : null, at = now();
          if (d && (d.status === "sent" || d.status === "dead")) return { skip: "duplicate" };
          if (d && d.status === "sending" && d.leaseUntil > at) return { skip: "in-flight" };
          const next = {
            uid,
            notificationId: id,
            status: "sending",
            leaseUntil: at + LEASE_MS,
            attempts: (d && d.attempts || 0) + 1,
            sent: d && d.sent || [],
            createdAt: d && d.createdAt || at,
            updatedAt: at,
            expireAt: new Date(at + 90 * 864e5)
          };
          t.set(ref, next);
          return { state: next };
        });
      } catch (e) {
        message.retry({ delaySeconds: Math.max(1, Math.round(retryDelaySeconds / 6)) });
        log("push consumer: record unavailable", JSON.stringify(tag));
        return "retry:record-unavailable";
      }
      if (claim.skip === "duplicate") {
        message.ack();
        return "duplicate";
      }
      if (claim.skip === "in-flight") {
        message.retry({ delaySeconds: Math.max(1, Math.round(retryDelaySeconds / 3)) });
        return "retry:in-flight";
      }
      const finish = /* @__PURE__ */ __name(async (fields) => ref.update({ ...fields, leaseUntil: 0, updatedAt: now() }), "finish");
      let notification;
      try {
        notification = (await db.doc("parents/" + uid + "/notifications/" + id).get()).data();
      } catch (e) {
        await finish({ status: "failed" }).catch(() => {
        });
        message.retry({ delaySeconds: retryDelaySeconds });
        return "retry:read";
      }
      if (!notification) {
        await finish({ status: "sent", note: "notification-gone" });
        message.ack();
        return "gone";
      }
      const session = createSession({ alreadySent: claim.state.sent, chunk: notification.category === "update" ? 25 : chunk, attempt: message.attempts || 1 });
      const store = runtime2.currentContext && runtime2.currentContext();
      if (store) store.pushSession = session;
      try {
        await core2.deliverNotification.run({ params: { uid, id }, id: "queue-" + id, data: { data: /* @__PURE__ */ __name(() => notification, "data") } });
        if (deps.afterDeliver) await deps.afterDeliver(session);
      } catch (e) {
        await finish({ status: "failed", sent: [...claim.state.sent, ...session.delivered], error: String(e && (e.code || e.name) || "error").slice(0, 60) }).catch(() => {
        });
        message.retry({ delaySeconds: retryDelaySeconds });
        log("push consumer: delivery error, will retry", JSON.stringify({ ...tag, error: String(e && (e.code || e.name) || "error").slice(0, 40) }));
        return "retry:error";
      } finally {
        if (store) store.pushSession = null;
      }
      const sent = [.../* @__PURE__ */ new Set([...claim.state.sent, ...session.delivered])];
      if (session.transient.length) {
        await finish({ status: "failed", sent });
        message.retry({ delaySeconds: retryDelaySeconds });
        log("push consumer: transient FCM failure, will retry", JSON.stringify({ ...tag, failedDevices: session.transient.length, deliveredDevices: session.delivered.length }));
        return "retry:transient(" + session.transient.length + ")";
      }
      if (session.deferred) {
        await finish({ status: "failed", sent });
        await queue.send({ v: 1, uid, id });
        message.ack();
        return "continued(" + session.delivered.length + ")";
      }
      await finish({ status: "sent", sent });
      message.ack();
      return "delivered(" + session.delivered.length + ")";
    }
    __name(consume, "consume");
    async function deadLetter(message, { db, now = Date.now, log = console.error }) {
      const { uid, id } = message.body || {};
      if (typeof uid === "string" && typeof id === "string" && uid && id && !uid.includes("/") && !id.includes("/")) {
        await db.doc(RECORDS + "/" + uid + "_" + id).set({ status: "dead", leaseUntil: 0, deadAt: now() }, { merge: true }).catch(() => {
        });
        log("push dead-lettered", JSON.stringify({ family: short(uid), notification: short(id), attempts: message.attempts }));
      }
      message.ack();
      return "dead";
    }
    __name(deadLetter, "deadLetter");
    module2.exports = { queueEnabled, enqueue, enqueueFailed, consume, deadLetter, createSession, RECORDS, LEASE_MS, hash };
  }
});

// src/worker.js
var worker_exports = {};
__export(worker_exports, {
  default: () => worker_default
});
function exposeEnv(env2) {
  if (typeof process !== "undefined" && process.env) {
    for (const [k, v] of Object.entries(env2 || {})) if (typeof v === "string") process.env[k] = v;
  }
}
var import_functions, import_runtime, import_http, import_push, import_cron, import_push_queue, runHandler, json, flushPushes, queueDeps, background, worker_default;
var init_worker = __esm({
  "src/worker.js"() {
    import_functions = __toESM(require_functions());
    import_runtime = __toESM(require_runtime());
    import_http = __toESM(require_http());
    import_push = __toESM(require_push());
    import_cron = __toESM(require_cron());
    import_push_queue = __toESM(require_push_queue());
    ({ runHandler, json } = import_http.default);
    ({ flushPushes } = import_push.default);
    queueDeps = /* @__PURE__ */ __name((env2) => ({
      core: import_functions.default,
      runtime: import_runtime.default,
      db: import_runtime.default.firestore(),
      queue: env2.PUSH_QUEUE,
      chunk: Math.max(1, Math.min(10, Number(env2.PUSH_QUEUE_CHUNK || 4))),
      retryDelaySeconds: Math.max(1, Number(env2.PUSH_QUEUE_RETRY_DELAY || 30))
    }), "queueDeps");
    __name(exposeEnv, "exposeEnv");
    background = /* @__PURE__ */ __name((ctx, promise) => ctx && ctx.waitUntil ? (ctx.waitUntil(promise), void 0) : promise, "background");
    worker_default = {
      async fetch(request, env2, ctx) {
        exposeEnv(env2);
        const { pathname } = new URL(request.url);
        try {
          try {
            import_runtime.default.projectId();
          } catch (e) {
            console.error("Misconfigured: " + e.message);
            return json(503, { message: "The service is not configured." });
          }
          if (pathname === "/health") return json(200, { ok: true, project: import_runtime.default.projectId(), simulation: import_runtime.default.simulationEligible() });
          if (pathname === "/starKidsApi" || pathname === "/api") {
            if (request.method !== "POST") return json(405, { message: "POST required." });
            const store = import_runtime.default.newContext();
            const response = await import_runtime.default.withContext(store, () => runHandler(import_functions.default.starKidsApi, request));
            import_runtime.default.logDiagnostics(store, { kind: "request", status: response.status });
            if (store.notes.length && import_push_queue.default.queueEnabled(env2)) await background(ctx, import_push_queue.default.enqueue(env2.PUSH_QUEUE, store.notes).catch((e) => import_push_queue.default.enqueueFailed(e, store.notes, "request")));
            else if (store.notes.length) await background(ctx, import_runtime.default.withContext(store, () => flushPushes(import_functions.default, store)).catch((e) => console.error("push flush failed", e && e.message)));
            return response;
          }
          if (pathname === "/admobSsv" || pathname === "/ssv") return await runHandler(import_functions.default.admobSsv, request);
          return json(404, { message: "Not found." });
        } catch (e) {
          console.error("Unhandled", e && e.message);
          return json(503, { message: "The service could not complete this request. Please try again." });
        }
      },
      // Scheduled jobs. Double-guarded: wrangler.toml has no [triggers], AND nothing runs unless the
      // CRON_ENABLED variable is explicitly "true". Each invocation does one bounded slice (see cron.cjs).
      async scheduled(event, env2, ctx) {
        exposeEnv(env2);
        if (env2.CRON_ENABLED !== "true") return;
        try {
          import_runtime.default.projectId();
        } catch (e) {
          console.error("Misconfigured: " + e.message);
          return;
        }
        const store = import_runtime.default.newContext();
        await import_runtime.default.withContext(store, async () => {
          try {
            const r = await import_cron.default.tick(import_functions.default, { log: /* @__PURE__ */ __name((m, d) => console.log("cron", m, d ? JSON.stringify(d) : ""), "log") });
            console.log("cron tick", JSON.stringify({ job: r.job, skipped: r.skipped, subrequests: r.subrequests }));
            if (store.notes.length && import_push_queue.default.queueEnabled(env2)) await import_push_queue.default.enqueue(env2.PUSH_QUEUE, store.notes).catch((e) => import_push_queue.default.enqueueFailed(e, store.notes, "cron"));
            else if (store.notes.length) await flushPushes(import_functions.default, store);
          } catch (e) {
            console.error("cron tick failed", e && e.message);
          }
        });
      },
      // Push queue consumer (and dead-letter consumer). Only invoked when a queue is bound to this Worker; it does nothing
      // unless PUSH_QUEUE_ENABLED === "true". One message per invocation keeps the CPU of each invocation bounded.
      async queue(batch, env2) {
        exposeEnv(env2);
        const deps = queueDeps(env2);
        const dead = !!env2.PUSH_DLQ_NAME && batch.queue === env2.PUSH_DLQ_NAME;
        for (const message of batch.messages) {
          if (env2.PUSH_QUEUE_ENABLED !== "true") {
            message.retry({ delaySeconds: 300 });
            continue;
          }
          try {
            import_runtime.default.projectId();
          } catch (e) {
            console.error("Misconfigured: " + e.message);
            message.retry({ delaySeconds: 60 });
            continue;
          }
          const store = import_runtime.default.newContext();
          let outcome = "error";
          await import_runtime.default.withContext(store, () => dead ? import_push_queue.default.deadLetter(message, deps) : import_push_queue.default.consume(message, deps)).then((o) => {
            outcome = String(o);
          }).catch((e) => {
            console.error("push consumer failed", e && (e.code || e.name));
            message.retry({ delaySeconds: deps.retryDelaySeconds });
          });
          import_runtime.default.logDiagnostics(store, {
            kind: dead ? "dlq" : "consumer",
            outcome,
            attempt: message.attempts,
            queueDelayMs: message.timestamp ? Date.now() - new Date(message.timestamp).getTime() : void 0
          });
        }
      }
    };
  }
});

// server/node-server.cjs
var require_node_server = __commonJS({
  "server/node-server.cjs"(exports2, module2) {
    "use strict";
    require_register_shims();
    var http2 = require("node:http");
    var fs = require("node:fs");
    var MAX_BODY_BYTES = 14e5;
    var ConfigError = class extends Error {
      static {
        __name(this, "ConfigError");
      }
    };
    function buildEnv(src = process.env) {
      const project = src.FIREBASE_PROJECT_ID;
      if (!project || !/^[a-z][a-z0-9-]{4,28}[a-z0-9]$/.test(project)) throw new ConfigError("FIREBASE_PROJECT_ID is missing or invalid.");
      const allowed = (src.ALLOWED_PROJECT_IDS || "starkids-test").split(",").map((s) => s.trim()).filter(Boolean);
      if (!allowed.includes(project)) throw new ConfigError('Project "' + project + '" is not in ALLOWED_PROJECT_IDS (' + allowed.join(", ") + "). Refusing to start.");
      const env2 = { FIREBASE_PROJECT_ID: project, CRON_ENABLED: src.CRON_ENABLED === "true" ? "true" : "false", ADMOB_REWARDED_AD_UNITS: src.ADMOB_REWARDED_AD_UNITS || "" };
      if (src.PUSH_QUEUE_ENABLED === "true") {
        env2.PUSH_QUEUE_ENABLED = "true";
        for (const k of ["PUSH_QUEUE_CHUNK", "PUSH_QUEUE_RETRY_DELAY"]) if (src[k]) env2[k] = String(src[k]);
      }
      if (src.FCM_EMULATOR_URL && src.FIRESTORE_EMULATOR_HOST) env2.FCM_EMULATOR_URL = src.FCM_EMULATOR_URL;
      if (src.FIRESTORE_EMULATOR_HOST) return env2;
      const file = src.SERVICE_ACCOUNT_FILE;
      let text;
      if (src.SERVICE_ACCOUNT_JSON_B64) text = Buffer.from(String(src.SERVICE_ACCOUNT_JSON_B64).trim(), "base64").toString("utf8").trim();
      else if (src.SERVICE_ACCOUNT_JSON) text = String(src.SERVICE_ACCOUNT_JSON).trim();
      else if (file) {
        try {
          text = fs.readFileSync(file, "utf8").trim();
        } catch (_) {
          throw new ConfigError("SERVICE_ACCOUNT_FILE could not be read.");
        }
      } else throw new ConfigError("SERVICE_ACCOUNT_FILE is required (path to the service-account JSON, kept outside the repository), or SERVICE_ACCOUNT_JSON_B64 / SERVICE_ACCOUNT_JSON.");
      text = text.replace(/^﻿/, "");
      let sa;
      try {
        sa = JSON.parse(text);
      } catch (_) {
        throw new ConfigError("SERVICE_ACCOUNT_FILE is not valid JSON.");
      }
      if (sa.type !== "service_account" || !sa.client_email || !sa.private_key) throw new ConfigError("SERVICE_ACCOUNT_FILE is not a service-account key.");
      if (sa.project_id !== project) throw new ConfigError("The service-account key belongs to a different project than FIREBASE_PROJECT_ID. Refusing to start.");
      env2.SERVICE_ACCOUNT_JSON = text;
      return env2;
    }
    __name(buildEnv, "buildEnv");
    function clientAddress(getHeader, peer, { trustProxy = false, hops = 1 } = {}) {
      if (!trustProxy) return peer;
      const parts = String(getHeader("x-forwarded-for") || "").split(",").map((s) => s.trim()).filter(Boolean);
      const n = Math.max(1, Math.min(5, Math.floor(Number(hops)) || 1));
      const pick = parts.length >= n ? parts[parts.length - n] : "";
      return /^[0-9a-fA-F:.]{2,45}$/.test(pick) ? pick : peer;
    }
    __name(clientAddress, "clientAddress");
    function readCronSecret(src = process.env) {
      const s = src.CRON_SECRET;
      if (s === void 0 || s === "") return "";
      if (typeof s !== "string" || s.length < 24) throw new ConfigError("CRON_SECRET must be at least 24 characters.");
      return s;
    }
    __name(readCronSecret, "readCronSecret");
    var CRON_PATH = "/internal/cron-tick";
    async function readBody(req) {
      const chunks = [];
      let size = 0;
      for await (const c of req) {
        size += c.length;
        if (size > MAX_BODY_BYTES) {
          const e = new Error("too large");
          e.tooLarge = true;
          throw e;
        }
        chunks.push(c);
      }
      return Buffer.concat(chunks);
    }
    __name(readBody, "readBody");
    function createApp({ env: env2, worker, trustProxy = false, proxyHops = 1, cronSecret = "", logClientIp = false, log = /* @__PURE__ */ __name(() => {
    }, "log") }) {
      const pending = /* @__PURE__ */ new Set();
      let running = false, warnedShortChain = false;
      const runTick = /* @__PURE__ */ __name(async () => {
        if (running) return { running: true };
        running = true;
        try {
          await worker.scheduled({}, env2, ctx);
          return { ran: true };
        } catch (e) {
          log("cron failed: " + (e && e.message));
          return { failed: true };
        } finally {
          running = false;
        }
      }, "runTick");
      const secretOk = /* @__PURE__ */ __name((given) => {
        if (!cronSecret || typeof given !== "string") return false;
        const a = require("node:crypto").createHash("sha256").update(given).digest(), b = require("node:crypto").createHash("sha256").update(cronSecret).digest();
        return require("node:crypto").timingSafeEqual(a, b);
      }, "secretOk");
      const ctx = {
        waitUntil(p) {
          const t = Promise.resolve(p).catch((e) => log("background task failed: " + (e && e.message))).finally(() => pending.delete(t));
          pending.add(t);
        },
        passThroughOnException() {
        }
      };
      const server = http2.createServer(async (req, res) => {
        const started = Date.now();
        const send = /* @__PURE__ */ __name((status, body) => {
          res.writeHead(status, { "content-type": "application/json", "cache-control": "no-store" });
          res.end(body);
        }, "send");
        try {
          const headers = new Headers();
          for (const [k, v] of Object.entries(req.headers)) {
            if (typeof v === "string") headers.set(k, v);
            else if (Array.isArray(v)) headers.set(k, v.join(", "));
          }
          const peer = req.socket.remoteAddress || "unknown";
          const addr = clientAddress((n) => headers.get(n), peer, { trustProxy, hops: proxyHops });
          if (trustProxy && addr === peer && !warnedShortChain) {
            warnedShortChain = true;
            log("WARNING: TRUST_PROXY is on but X-Forwarded-For had no usable entry at TRUSTED_PROXY_HOPS=" + proxyHops + "; using the proxy address (all clients would share one rate limit). Check the hop count.");
          }
          headers.delete("x-forwarded-for");
          headers.delete("cf-connecting-ip");
          headers.set("cf-connecting-ip", addr);
          if (new URL("http://x" + req.url).pathname === CRON_PATH) {
            if (req.method !== "POST" || !secretOk(req.headers["x-cron-secret"])) return send(404, JSON.stringify({ message: "Not found." }));
            const r = await runTick();
            return send(200, JSON.stringify({ ok: true, ...r }));
          }
          const hasBody = req.method !== "GET" && req.method !== "HEAD";
          const body = hasBody ? await readBody(req) : void 0;
          const request = new Request(
            "http://" + (req.headers.host || "localhost") + req.url,
            { method: req.method, headers, body: hasBody && body.length ? body : void 0 }
          );
          const response = await worker.fetch(request, env2, ctx);
          const out = Buffer.from(await response.arrayBuffer());
          const h = {};
          response.headers.forEach((v, k) => {
            h[k] = v;
          });
          res.writeHead(response.status, h);
          res.end(out);
          const op = req.url.includes("op=") ? " " + req.url.split("op=")[1].split("&")[0].slice(0, 30) : "";
          log(req.method + " " + req.url.split("?")[0] + op + " " + response.status + " " + (Date.now() - started) + "ms" + (logClientIp ? " ip=" + addr : ""));
        } catch (e) {
          if (e && e.tooLarge) {
            send(413, JSON.stringify({ message: "Request too large." }));
            return;
          }
          log("unhandled: " + (e && e.message));
          if (!res.headersSent) send(503, JSON.stringify({ message: "The service could not complete this request. Please try again." }));
        }
      });
      server.requestTimeout = 6e4;
      server.headersTimeout = 15e3;
      server.keepAliveTimeout = 5e3;
      let timer = null;
      const startCron = /* @__PURE__ */ __name((intervalMs) => {
        if (env2.CRON_ENABLED !== "true" || timer) return;
        timer = setInterval(() => {
          runTick();
        }, intervalMs);
        timer.unref();
      }, "startCron");
      const stop = /* @__PURE__ */ __name(async () => {
        if (timer) clearInterval(timer);
        server.closeAllConnections && server.closeAllConnections();
        await new Promise((r) => server.close(r));
        await Promise.race([Promise.allSettled([...pending]), new Promise((r) => setTimeout(r, 5e3))]);
      }, "stop");
      return { server, startCron, stop, pending };
    }
    __name(createApp, "createApp");
    function attachLocalQueue(env2, worker, log = () => {
    }) {
      const { createLocalQueue } = require_local_queue();
      const q = createLocalQueue({ name: "push-local", consumer: /* @__PURE__ */ __name((batch) => worker.queue(batch, env2), "consumer"), log });
      env2.PUSH_QUEUE = q;
      env2.PUSH_DLQ_NAME = q.dlqName;
      return q;
    }
    __name(attachLocalQueue, "attachLocalQueue");
    async function main() {
      let env2, cronSecret;
      try {
        env2 = buildEnv();
        cronSecret = readCronSecret();
      } catch (e) {
        console.error("Startup refused: " + e.message);
        process.exit(1);
      }
      process.on("unhandledRejection", (e) => console.error("unhandledRejection: " + (e && e.message)));
      process.on("uncaughtException", (e) => {
        console.error("uncaughtException: " + (e && e.message));
        setTimeout(() => process.exit(1), 200).unref();
      });
      const worker = (await Promise.resolve().then(() => (init_worker(), worker_exports))).default;
      const host = process.env.HOST || "127.0.0.1", port2 = Number(process.env.PORT || 8787);
      const log = /* @__PURE__ */ __name((m) => console.log((/* @__PURE__ */ new Date()).toISOString().slice(11, 23), m), "log");
      if (env2.PUSH_QUEUE_ENABLED === "true") attachLocalQueue(env2, worker, log);
      const trustProxy = process.env.TRUST_PROXY === "true", proxyHops = Math.max(1, Math.min(5, parseInt(process.env.TRUSTED_PROXY_HOPS, 10) || 1));
      const app = createApp({ env: env2, worker, trustProxy, proxyHops, cronSecret, logClientIp: process.env.LOG_CLIENT_IP === "true", log });
      app.server.listen(port2, host, () => {
        console.log("StarKids backend (Node) listening on http://" + host + ":" + port2 + " | project " + env2.FIREBASE_PROJECT_ID + " | " + (process.env.FIRESTORE_EMULATOR_HOST ? "EMULATOR" : "service account loaded") + " | cron " + (env2.CRON_ENABLED === "true" ? "ON" : "off") + " | push " + (env2.PUSH_QUEUE ? "local queue" : "inline") + " | client ip " + (trustProxy ? "from X-Forwarded-For, " + proxyHops + " trusted hop(s) from the right" : "socket address") + " | cron endpoint " + (cronSecret ? "on" : "off"));
        app.startCron(Number(process.env.CRON_INTERVAL_MS || 6e4));
      });
      const shutdown = /* @__PURE__ */ __name(() => app.stop().then(() => process.exit(0)), "shutdown");
      process.on("SIGINT", shutdown);
      process.on("SIGTERM", shutdown);
    }
    __name(main, "main");
    module2.exports = { buildEnv, createApp, attachLocalQueue, clientAddress, readCronSecret, main, ConfigError, CRON_PATH };
    if (require.main === module2) main();
  }
});

// server/hostinger-entry.cjs
if (!process.env.HOST) process.env.HOST = "0.0.0.0";
var env = process.env;
var port = env.PORT;
console.log("[boot] node " + process.version + " | PORT=" + (port === void 0 ? "unset (default 8787)" : /^\d+$/.test(port) ? port : "NOT A NUMBER") + " | HOST=" + env.HOST + " | project=" + (env.FIREBASE_PROJECT_ID || "MISSING") + " | key=" + (env.SERVICE_ACCOUNT_JSON_B64 ? "base64 set" : env.SERVICE_ACCOUNT_JSON ? "json set" : env.SERVICE_ACCOUNT_FILE ? "file path set" : "MISSING") + " | cron secret=" + (env.CRON_SECRET ? "set" : "not set") + " | proxy trusted=" + (env.TRUST_PROXY === "true" ? "yes, hops " + (env.TRUSTED_PROXY_HOPS || "1") : "no"));
Promise.resolve().then(() => require_node_server().main()).catch((e) => {
  console.error("Startup failed: " + (e && e.message));
  process.exit(1);
});
