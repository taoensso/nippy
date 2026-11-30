(ns taoensso.nippy.io
  "Private low-level utils for reading/writing data, don't use."
  (:require
   [taoensso.truss  :as truss]
   [taoensso.encore :as enc]
   [taoensso.nippy
    [impl   :as impl]
    [schema :as sc]])

  (:import
   [taoensso.nippy.impl Cached CacheState SharedDict]
   [java.nio.charset StandardCharsets]
   [java.nio ByteBuffer BufferOverflowException]
   [java.io
    DataOutput       DataInput
    DataOutputStream DataInputStream
    ByteArrayOutputStream ByteArrayInputStream]))

;;;;

(def ^:private ^ThreadLocal tl:required-capacity (enc/threadlocal 0))

(defn- bb-advance   [^ByteBuffer bb ^long n] (.position bb (+ (.position bb) n)) bb)
(defn- bb-readable! [^ByteBuffer bb ^long n] (when (> n (.remaining bb)) (throw (java.io.EOFException. (str "ByteBuffer underflow: need " n " bytes, have " (.remaining bb) ".")))))
(defn- bb-writable! [^ByteBuffer bb ^long n]
  (when (> n (.remaining bb))
    (.set tl:required-capacity (+ (.position bb) n))
    (throw (BufferOverflowException.))))
(defn  bb-big-endian!
  ^ByteBuffer [^ByteBuffer bb]
  (when-not (= (.order bb) java.nio.ByteOrder/BIG_ENDIAN)
    (throw
      (IllegalArgumentException.
        (str "ByteBuffer must use BIG_ENDIAN order for DataInput/DataOutput semantics (have " (.order bb) ")."))))
  bb)

;;;; Writing

(defprotocol IWriteTypedNoMeta    (write-typed      [_ ^ByteBuffer bb dout_] "Writes given object as type-prefixed bytes. Excludes IObj meta."))
(defprotocol IWriteTypedWithMeta  (write-typed-meta [_ ^ByteBuffer bb dout_] "Writes given IObj as type-prefixed bytes. Includes metadata."))
(defprotocol IWriteTypedNoMetaDin (write-typed-din  [_ ^DataOutput    dout ] "Writes given object as type-prefixed bytes. Excludes IObj meta. Takes legacy `DataInput`, used for custom extensions."))
(defprotocol ^:private IStreamKind
  (stream-kind [_]
    "Returns this native writer's ?streaming strategy. Registered in parallel
    with `IWriteTypedNoMeta` so both use identical protocol dispatch."))

(enc/declare-remote ^:dynamic taoensso.nippy/*incl-metadata?*)

(defmacro write-typed+meta* "Like `write-typed+meta`, but takes a pre-read `*incl-metadata?*`."
  [x bb dout_ incl-meta?]
  `(let [x# ~x]
     (if (and ~incl-meta? (instance? clojure.lang.IObj x#))
       (write-typed-meta x# ~bb ~dout_)
       (write-typed      x# ~bb ~dout_))))

(defmacro write-typed+meta [x bb dout_] `(write-typed+meta* ~x ~bb ~dout_ taoensso.nippy/*incl-metadata?*))

(declare fast-writers? write-double write-kw* write-str*) ; Defined below, used by `write-el`

(def ^:private fast-path-writers
  "`write-el`'s `instanceof` fast paths, in check order:
  [[<class> <sample-val> (fn [bb x]) -> <write-form>] ...].

  SINGLE SOURCE OF TRUTH for both `write-el` (which builds its `cond` from
  this) and `fast-writers?` (which uses the samples to detect an
  `extend-freeze` that must take precedence). Keeping two lists in sync by
  hand risked silently bypassing a user's writer.

  NB no type here may implement `IObj` (none can carry metadata), since the
  fast path skips the metadata check."
  [['clojure.lang.Keyword :kw (fn [bb x] `(write-kw*    ~bb ~x ~'-el-state))]
   ['String               ""  (fn [bb x] `(write-str*   ~bb ~x ~'-el-state))]
   ['Long                 0   (fn [bb x] `(write-long   ~bb ~x))]
   ['Double               0.0 (fn [bb x] `(write-double ~bb ~x))]])

(defmacro ^:private with-els
  "Establishes context for `write-el`, captured ONCE for a whole collection
  rather than re-read for each of its elements. Must wrap every `write-el`."
  {:style/indent 0}
  [& body]
  `(let [~'-el-fast?  (fast-writers?)
         ~'-el-meta?  taoensso.nippy/*incl-metadata?*
         ~'-el-state  (.get impl/tl:cache)]
     ~@body))

(defmacro ^:private write-el
  "Like `write-typed+meta`, but for collection elements. Must appear within
  `with-els`.

  Common types bypass protocol dispatch since mixed element types repeatedly
  miss Clojure's single-class protocol cache. Fast-path types cannot implement
  `IObj`, since their metadata check is skipped. Ref. `fast-path-writers`,
  `fast-writers?`."
  [x bb dout_]
  (let [x* (gensym "x")]
    `(let [~x* ~x]
       (if ~'-el-fast?
         (cond
           ~@(mapcat
               (fn [[class _ write-form]] [`(instance? ~class ~x*) (write-form bb x*)])
               fast-path-writers)
           :else (write-typed+meta* ~x* ~bb ~dout_ ~'-el-meta?))
         (write-typed+meta*         ~x* ~bb ~dout_ ~'-el-meta?)))))

(defmacro write-id        [bb id] `(.put      ~bb (unchecked-byte  ~id)))
(defmacro write-sm-ucount [bb  n] `(.put      ~bb (unchecked-byte (+ ~n Byte/MIN_VALUE)))) ; Unsigned
(defmacro write-sm-count  [bb  n] `(.put      ~bb (unchecked-byte    ~n)))
(defmacro write-md-count  [bb  n] `(.putShort ~bb (unchecked-short   ~n)))
(defmacro write-lg-count  [bb  n] `(.putInt   ~bb (int               ~n)))

(defn write-bytes-sm* [^ByteBuffer bb ^bytes ba] (let [len (alength ba)] (bb-writable! bb (+ 1 len)) (write-sm-ucount bb len) (.put bb ba 0 len))) ; Unsigned
(defn write-bytes-sm  [^ByteBuffer bb ^bytes ba] (let [len (alength ba)] (bb-writable! bb (+ 1 len)) (write-sm-count  bb len) (.put bb ba 0 len)))
(defn write-bytes-md  [^ByteBuffer bb ^bytes ba] (let [len (alength ba)] (bb-writable! bb (+ 2 len)) (write-md-count  bb len) (.put bb ba 0 len)))
(defn write-bytes-lg  [^ByteBuffer bb ^bytes ba] (let [len (alength ba)] (bb-writable! bb (+ 4 len)) (write-lg-count  bb len) (.put bb ba 0 len)))
(defn write-bytes     [^ByteBuffer bb ^bytes ba]
  (let [len (alength ba)]
    (if (zero? len)
      (do (bb-writable! bb 1) (write-id bb sc/id-byte-array-0))
      (do
        (enc/cond
          (impl/sm-count? len) (do (bb-writable! bb (+ 2 len)) (write-id bb sc/id-byte-array-sm) (write-sm-count bb len))
          (impl/md-count? len) (do (bb-writable! bb (+ 3 len)) (write-id bb sc/id-byte-array-md) (write-md-count bb len))
          :else                (do (bb-writable! bb (+ 5 len)) (write-id bb sc/id-byte-array-lg) (write-lg-count bb len)))

        (.put bb ba 0 len)))))

(defmacro write-dyn-array-lg
  "Writes an array of dynamic (individually type-prefixed) elements."
  [^ByteBuffer bb dout_ arr alen id]
  `(do
     (write-id       ~bb ~id)
     (write-lg-count ~bb ~alen)
     (with-els (dotimes [idx# ~alen] (write-el (aget ~arr idx#) ~bb ~dout_)))))

(defn write-biginteger [^ByteBuffer bb ^BigInteger n] (write-bytes-lg bb (.toByteArray n)))

(defn write-str-sm* [^ByteBuffer bb ^String s] (write-bytes-sm* bb (.getBytes s StandardCharsets/UTF_8)))
(defn write-str-sm  [^ByteBuffer bb ^String s] (write-bytes-sm  bb (.getBytes s StandardCharsets/UTF_8)))
(defn write-str-md  [^ByteBuffer bb ^String s] (write-bytes-md  bb (.getBytes s StandardCharsets/UTF_8)))
(defn write-str-lg  [^ByteBuffer bb ^String s] (write-bytes-lg  bb (.getBytes s StandardCharsets/UTF_8)))
(defn write-str     [^ByteBuffer bb ^String s]
  (if (identical? s "")
    (do (bb-writable! bb 1) (write-id bb sc/id-str-0))
    (let [ba  (.getBytes s StandardCharsets/UTF_8)
          len (alength ba)]
      (enc/cond
        (when     (impl/pack-unsigned?) (impl/sm-ucount? len)) (do (bb-writable! bb (+ 2 len)) (write-id bb sc/id-str-sm*) (write-sm-ucount bb len))
        (when-not (impl/pack-unsigned?) (impl/sm-count?  len)) (do (bb-writable! bb (+ 2 len)) (write-id bb sc/id-str-sm_) (write-sm-count  bb len))
                                        (impl/md-count?  len)  (do (bb-writable! bb (+ 3 len)) (write-id bb sc/id-str-md)  (write-md-count  bb len))
        :else                                                  (do (bb-writable! bb (+ 5 len)) (write-id bb sc/id-str-lg)  (write-lg-count  bb len)))
      (.put bb ba 0 len))))

(defn write-kw [^ByteBuffer bb ^clojure.lang.Keyword kw]
  (let [s   (.toString kw)
        ba  (.getBytes s StandardCharsets/UTF_8)
        len (dec (alength ba))]
    (enc/cond
      (impl/sm-count? len) (do (bb-writable! bb (+ 2 len)) (write-id bb sc/id-kw-sm) (write-sm-count bb len))
      (impl/md-count? len) (do (bb-writable! bb (+ 3 len)) (write-id bb sc/id-kw-md) (write-md-count bb len))
      :else                (truss/ex-info! "Keyword too long" {:name s}))
    (.put bb ba 1 len)))

(defn write-sym [^ByteBuffer bb ^clojure.lang.Symbol sym]
  (let [s   (.toString sym)
        ba  (.getBytes s StandardCharsets/UTF_8)
        len (alength ba)]
    (enc/cond
      (impl/sm-count? len) (do (bb-writable! bb (+ 2 len)) (write-id bb sc/id-sym-sm) (write-sm-count bb len))
      (impl/md-count? len) (do (bb-writable! bb (+ 3 len)) (write-id bb sc/id-sym-md) (write-md-count bb len))
      :else                (truss/ex-info! "Symbol too long" {:name s}))
    (.put bb ba 0 len)))

(defn write-long-legacy [^ByteBuffer bb ^long n]
  (enc/cond
    (zero? n) (write-id bb sc/id-long-0)
    (pos?  n)
    (enc/cond
      (<= n    Byte/MAX_VALUE) (do (write-id bb sc/id-long-sm_) (.put      bb (unchecked-byte  n)))
      (<= n   Short/MAX_VALUE) (do (write-id bb sc/id-long-md_) (.putShort bb (unchecked-short n)))
      (<= n Integer/MAX_VALUE) (do (write-id bb sc/id-long-lg_) (.putInt   bb (int n)))
      :else                    (do (write-id bb sc/id-long-xl)  (.putLong  bb      n)))

    :else
    (enc/cond
      (>= n    Byte/MIN_VALUE) (do (write-id bb sc/id-long-sm_) (.put      bb (unchecked-byte  n)))
      (>= n   Short/MIN_VALUE) (do (write-id bb sc/id-long-md_) (.putShort bb (unchecked-short n)))
      (>= n Integer/MIN_VALUE) (do (write-id bb sc/id-long-lg_) (.putInt   bb (int n)))
      :else                    (do (write-id bb sc/id-long-xl)  (.putLong  bb      n)))))

(defn write-long [^ByteBuffer bb ^long n]
  ;; Note: keep test unwrapped (no `not`) so that it stays a compile-time constant
  (if (impl/pack-unsigned?)
    (enc/cond
      (zero? n) (write-id bb sc/id-long-0)
      (pos?  n)
      (enc/cond
        (<= n impl/range-ubyte)  (do (write-id bb sc/id-long-pos-sm) (.put      bb (unchecked-byte  (+ n    Byte/MIN_VALUE))))
        (<= n impl/range-ushort) (do (write-id bb sc/id-long-pos-md) (.putShort bb (unchecked-short (+ n   Short/MIN_VALUE))))
        (<= n impl/range-uint)   (do (write-id bb sc/id-long-pos-lg) (.putInt   bb (int             (+ n Integer/MIN_VALUE))))
        :else                    (do (write-id bb sc/id-long-xl)     (.putLong  bb                     n)))

      ;; Would overflow on `(- n)` below, and is too large to pack anyway
      (== n Long/MIN_VALUE) (do (write-id bb sc/id-long-xl) (.putLong bb n))

      :else
      (let [y (- n)]
        (enc/cond
          (<= y impl/range-ubyte)  (do (write-id bb sc/id-long-neg-sm) (.put      bb (unchecked-byte  (+ y    Byte/MIN_VALUE))))
          (<= y impl/range-ushort) (do (write-id bb sc/id-long-neg-md) (.putShort bb (unchecked-short (+ y   Short/MIN_VALUE))))
          (<= y impl/range-uint)   (do (write-id bb sc/id-long-neg-lg) (.putInt   bb (int             (+ y Integer/MIN_VALUE))))
          :else                    (do (write-id bb sc/id-long-xl)     (.putLong  bb                     n)))))

    (write-long-legacy bb n)))

(defn write-double [^ByteBuffer bb ^double n]
  (if (== (Double/doubleToRawLongBits n) 0) ; +0.0 only, -0.0 needs its sign
    (do (write-id bb sc/id-double-0))
    (do (write-id bb sc/id-double) (.putDouble bb n))))

;; Coll headers (id + count) are written by BOTH the buffered writers below and
;; the streaming writer (see `write-typed+meta-to-out!`). They're macros so that
;; there's a single source of truth while the buffered writers keep emitting
;; the header logic inline, i.e. without adding a call on the hot path.

(defmacro write-coll-header*
  "Writes coll id + count, packing sm counts as unsigned when enabled."
  [bb id-0 id-sm* id-sm_ id-md id-lg cnt]
  `(let [cnt# ~cnt]
     (enc/cond
       (do                             (zero?           cnt#)) (do (write-id ~bb ~id-0))
       (when     (impl/pack-unsigned?) (impl/sm-ucount? cnt#)) (do (write-id ~bb ~id-sm*) (write-sm-ucount ~bb cnt#))
       (when-not (impl/pack-unsigned?) (impl/sm-count?  cnt#)) (do (write-id ~bb ~id-sm_) (write-sm-count  ~bb cnt#))
                                       (impl/md-count?  cnt#)  (do (write-id ~bb ~id-md)  (write-md-count  ~bb cnt#))
       :else                                                   (do (write-id ~bb ~id-lg)  (write-lg-count  ~bb cnt#)))))

(defmacro write-coll-header
  "Writes coll id + count."
  [bb id-0 id-sm id-md id-lg cnt]
  `(let [cnt# ~cnt]
     (enc/cond
       (zero?          cnt#) (do (write-id ~bb ~id-0))
       (impl/sm-count? cnt#) (do (write-id ~bb ~id-sm) (write-sm-count ~bb cnt#))
       (impl/md-count? cnt#) (do (write-id ~bb ~id-md) (write-md-count ~bb cnt#))
       :else                 (do (write-id ~bb ~id-lg) (write-lg-count ~bb cnt#)))))

(defn write-vec [^ByteBuffer bb dout_ v]
  (let [cnt (count v)]
    (write-coll-header* bb sc/id-vec-0 sc/id-vec-sm* sc/id-vec-sm_ sc/id-vec-md sc/id-vec-lg cnt)
    (when-not (zero? cnt)
      (with-els (run! (fn [el] (write-el el bb dout_)) v)))))

(defn write-kvs
  ([^ByteBuffer bb dout_ id-lg coll]
   (let [cnt (count coll)]
     (write-id       bb id-lg)
     (write-lg-count bb cnt)
     (with-els
       (enc/run-kv!
         (fn [k v]
           (write-el k bb dout_)
           (write-el v bb dout_))
         coll))))

  ([^ByteBuffer bb dout_ id-empty id-sm id-md id-lg coll]
   (let [cnt (count coll)]
     (write-coll-header bb id-empty id-sm id-md id-lg cnt)
     (when-not (zero? cnt)
       (with-els
         (enc/run-kv!
           (fn [k v]
             (write-el k bb dout_)
             (write-el v bb dout_))
           coll))))))

(defn write-counted-coll
  ([^ByteBuffer bb dout_ id-lg coll]
   (let [cnt (count coll)]
     (write-id       bb id-lg)
     (write-lg-count bb cnt)
     (with-els (reduce (fn [_ in] (write-el in bb dout_)) nil coll))))

  ([^ByteBuffer bb dout_ id-empty id-sm id-md id-lg coll]
   (let [cnt (count coll)]
     (write-coll-header bb id-empty id-sm id-md id-lg cnt)
     (when-not (zero? cnt)
       (with-els (reduce (fn [_ in] (write-el in bb dout_)) nil coll))))))

(defn write-uncounted-coll
  ([^ByteBuffer bb dout_ id-empty id-sm id-md id-lg coll] (write-counted-coll bb dout_ id-empty id-sm id-md id-lg coll)) ; Extra O(n) count
  ([^ByteBuffer bb dout_                      id-lg coll]
   ;; (assert (not (counted? coll)))
   (write-id bb id-lg)
   (let [cnt-idx   (.position bb)
         _         (.putInt   bb 0) ; lg-count placeholder
         ^long cnt (with-els (reduce (fn [^long cnt in] (write-el in bb dout_) (unchecked-inc cnt)) 0 coll))]
     (.putInt bb cnt-idx cnt))))

(defn write-coll
  ([^ByteBuffer bb dout_ id-lg coll]
   (if (counted? coll)
     (write-counted-coll   bb dout_ id-lg coll)
     (write-uncounted-coll bb dout_ id-lg coll)))

  ([^ByteBuffer bb dout_ id-empty id-sm id-md id-lg coll]
   (if (counted? coll)
     (write-counted-coll   bb dout_   id-empty   id-sm   id-md id-lg coll)
     (write-uncounted-coll bb dout_ #_id-empty #_id-sm #_id-md id-lg coll))))

(defn write-map
  "Micro-optimized `write-kvs` w/ id-map-0 id-map-sm id-map-md id-map-lg."
  [^ByteBuffer bb dout_ m is-metadata?]
  (let [cnt (count m)]
    (write-coll-header* bb sc/id-map-0 sc/id-map-sm* sc/id-map-sm_ sc/id-map-md sc/id-map-lg cnt)
    (when-not (zero? cnt)
      (with-els
        (reduce-kv
          (fn [_ k v]
            (if (enc/and? is-metadata? (fn? v) (qualified-symbol? k))
              (do
                (if (impl/target-release>= 340)
                  (write-id bb sc/id-meta-protocol-key)
                  (write-typed  impl/meta-protocol-key bb dout_))
                (write-id bb sc/id-nil))
              (do
                (write-el k bb dout_)
                (write-el v bb dout_))))
          nil
          m)))))

(defn write-set
  "Micro-optimized `write-counted-coll` w/ id-set-0 id-set-sm id-set-md id-set-lg."
  [^ByteBuffer bb dout_ s]
  (let [cnt (count s)]
    (write-coll-header* bb sc/id-set-0 sc/id-set-sm* sc/id-set-sm_ sc/id-set-md sc/id-set-lg cnt)
    (when-not (zero? cnt)
      (with-els (reduce (fn [_ in] (write-el in bb dout_)) nil s)))))

(defn write-sz
  "Writes given arg using Java `Serializable`.
  Returns true iff allowed."
  [^ByteBuffer bb x]
  (impl/when-debug (println (str "write-sz: " (type x))))
  (when (and (instance? java.io.Serializable x) (not (fn? x)))
    (let [class-name (.getName (class x))] ; Reflect
      (when (impl/freeze-serializable-allowed? class-name)
        (let [class-name-ba (.getBytes class-name StandardCharsets/UTF_8)
              len           (alength   class-name-ba)

              ;; Unrealistic, there's no `id-sz-lg`:
              _ (when-not (impl/md-count? len)
                  (truss/ex-info! "Serializable class name too long" {:name class-name}))

              ;; Serialize object to isolated ba, then write the length-prefixed ba to stream.
              ;; Can therefore later choose to skip OR deserialize with `readObject`.
              ;;
              ;; Note that we serialize BEFORE touching `bb`: `writeObject` often throws
              ;; (e.g. `NotSerializableException` on a nested field), and callers may then
              ;; try another writer - so we mustn't leave orphan header bytes behind.
              sz-ba
              (let [baos (ByteArrayOutputStream.)
                    dos  (DataOutputStream. baos)]
                (.writeObject (java.io.ObjectOutputStream. dos) x)
                (.toByteArray baos))]

          (if (impl/sm-count? len)
            (do (write-id bb sc/id-sz-sm) (write-bytes-sm bb class-name-ba))
            (do (write-id bb sc/id-sz-md) (write-bytes-md bb class-name-ba)))

          (write-bytes bb sz-ba)
          true)))))

(defn write-readable [^ByteBuffer bb x]
  (impl/when-debug (println (str "write-readable: " (type x))))
  (when (impl/seems-readable? x)
    (let [edn    (enc/pr-edn  x)
          edn-ba (.getBytes ^String edn StandardCharsets/UTF_8)
          len    (alength edn-ba)]
      (enc/cond
        (impl/sm-count? len) (do (write-id bb sc/id-reader-sm) (write-bytes-sm bb edn-ba))
        (impl/md-count? len) (do (write-id bb sc/id-reader-md) (write-bytes-md bb edn-ba))
        :else                (do (write-id bb sc/id-reader-lg) (write-bytes-lg bb edn-ba)))
      true)))

(defn write-cached-ref
  "Writes cache ref id (+ idx payload when idx > 7) for given idx <= 32767."
  [^ByteBuffer bb ^long idx]
  (if (impl/sm-count? idx)
    (case (int idx)
      0 (do (bb-writable! bb 1) (write-id bb sc/id-cached-0))
      1 (do (bb-writable! bb 1) (write-id bb sc/id-cached-1))
      2 (do (bb-writable! bb 1) (write-id bb sc/id-cached-2))
      3 (do (bb-writable! bb 1) (write-id bb sc/id-cached-3))
      4 (do (bb-writable! bb 1) (write-id bb sc/id-cached-4))
      5 (do (bb-writable! bb 1) (write-id bb sc/id-cached-5))
      6 (do (bb-writable! bb 1) (write-id bb sc/id-cached-6))
      7 (do (bb-writable! bb 1) (write-id bb sc/id-cached-7))
      (do   (bb-writable! bb 2) (write-id bb sc/id-cached-sm) (write-sm-count bb idx)))

    (if (impl/md-count? idx)
      (do (bb-writable! bb 3) (write-id bb sc/id-cached-md) (write-md-count bb idx))
      (truss/ex-info! "Cache ref idx out of range" {:idx idx}))))

(defn write-shared-dict-marker!
  "Activates the session's shared dict at its first hit by writing its marker,
  returns nil. The marker is a transparent prefix to the immediately following
  dict ref, so an unused dict emits no marker."
  [^ByteBuffer bb ^CacheState state]
  (let [^longs mut (.-mut state)]
    (when (zero? (aget mut 0))
      (let [^SharedDict dict (.-dict state)
            n (alength ^objects (.-entries dict))]
        (bb-writable!   bb 11)
        (write-id       bb sc/id-shared-dict)
        (write-md-count bb n)
        (.putLong       bb (aget ^longs (.-prefix-hashes dict) n))
        (aset mut 0 1))) ; Mutation alongside byte write, so both roll back together
    nil))

(defn- write-shared-dict-ref
  "Activates `state`'s dict when necessary, then writes its entry ref."
  [^ByteBuffer bb ^long idx ^CacheState state]
  (write-shared-dict-marker! bb state)
  (write-cached-ref bb idx))

(defn write-cached-kw
  "Like `write-cached` but specialized for cached keywords:
  uses bare kw cache keys (kws can't have meta, can't `.equals` the
  `[<val> <meta>]` keys used for manually cached vals), and writes kws
  directly (avoiding re-dispatch through the `Keyword` writer).

  NB session maps store session-RELATIVE idxs (`cache-restore!` depends on
  this); the active dict offset is added at ref-emission time only."
  [^ByteBuffer bb ^clojure.lang.Keyword kw ^CacheState state]
  (let [^SharedDict dict (.-dict state)]
    (enc/cond
      :if-let [didx (when dict (.get ^java.util.IdentityHashMap (.-kw-idxs dict) kw))]
      (write-shared-dict-ref bb (long didx) state) ; Ref to shared dict entry

      :let [^java.util.IdentityHashMap m (.-kw-idxs state)
            k    (impl/active-dict-count state)
            ?idx (.get m kw)]

      :if-let [idx ?idx]
      (write-cached-ref bb (+ k (long idx))) ; Ref to previously written kw

      :let [idx (impl/cache-idx-count state)]

      (impl/md-count? (+ (impl/dict-count state) idx))
      (do
        (.put m kw idx)
        (write-cached-ref bb (+ k idx))
        (write-kw bb kw))

      ;; Cache full, just freeze uncached (and don't grow cache)
      :else (write-kw bb kw))))

(defn write-cached-header!
  "Registers `x-val` in the cache and writes its cache ref id.
  Returns true iff `x-val` itself must still be written after the id.

  Shared by the buffered and streaming writers, so both agree on both the
  emitted bytes and the cache idxs they imply. NB the cache mutation happens
  here, alongside the id write, so a caller that discards the written bytes
  (see `stream-leaf!`) can undo both together."
  [^ByteBuffer bb x-val ^CacheState state]
  (enc/cond

    ;; Coalesce with auto-cached kws.
    ;; NB immediately caches (`cache` is the user explicitly requesting caching),
    ;; and writes the kw itself since kws are always leaves -
    ;; so nothing's left for the caller to write
    (and (keyword? x-val) (not (impl/custom-freezable? x-val)))
    (do (write-cached-kw bb x-val state) false)

    ;; Coalesce with dict strings (a session entry would shadow the
    ;; cheaper dict ref)
    :if-let
    [didx
     (when (string? x-val)
       (when-let [^SharedDict dict (.-dict state)]
         (when-not (impl/custom-freezable? x-val)
           (.get ^java.util.HashMap (.-str-idxs dict) x-val))))]

    (do (write-shared-dict-ref bb (long didx) state) false) ; Ref to shared dict entry

    :let
    [^java.util.HashMap m (.-freeze-idxs state)
     k     (impl/active-dict-count state)
     m-key [x-val (meta x-val)] ; Also check meta for equality
     ?idx  (.get m m-key)]

    :if-let [idx ?idx]
    (do (write-cached-ref bb (+ k (long idx))) false) ; Ref to previously written value

    :else
    (let [idx (impl/cache-idx-count state)]
      (when (impl/md-count? (+ (impl/dict-count state) idx)) ; Else cache full: no id, just freeze uncached
        (.put m m-key idx) ; NB session-relative idx, Ref. `cache-restore!`
        (write-cached-ref bb (+ k idx)))
      true)))

(defn write-cached [^ByteBuffer bb dout_ x-val ^CacheState state]
  (when (write-cached-header! bb x-val state)
    (write-typed+meta x-val bb dout_)))

(def ^:private ^:const max-seen-kws 32768) ; Bound memory use

(defn write-auto-cached-kw
  "Like `write-cached-kw` but starts caching only on a kw's SECOND
  occurrence per session (1st occurrence written plain), so that kws
  that never repeat don't pay any caching cost in the output.

  NB dict hits skip the 2nd-occurrence policy AND the seen tracking:
  a dict entry is already cached, so even a 1st occurrence is a tiny ref."
  [^ByteBuffer bb ^clojure.lang.Keyword kw ^CacheState state]
  (enc/cond
    :if-let [didx (when-let [^SharedDict dict (.-dict state)]
                    (.get ^java.util.IdentityHashMap (.-kw-idxs dict) kw))]
    (write-shared-dict-ref bb (long didx) state) ; Ref to shared dict entry

    :if-let [idx (.get ^java.util.IdentityHashMap (.-kw-idxs state) kw)]
    (write-cached-ref bb (+ (impl/active-dict-count state) (long idx))) ; Ref to previously written kw

    :let [^java.util.IdentityHashMap seen (.-seen-kws state)]

    (.containsKey seen kw) (write-cached-kw bb kw state) ; 2nd+ occurrence, start caching
    (< (.size seen) max-seen-kws)
    (do ; 1st occurrence
      (.put seen kw kw)
      (.add ^java.util.ArrayList (.-seen-log state) kw) ; For `cache-restore!`
      (write-kw bb kw))

    :else (write-kw bb kw) ; Seen-kws full
    ))

(defn write-kw*
  "Writes given keyword, auto-caching it in the given (current) session.
  Takes `state` so that callers writing many keywords
  can read `tl:cache` once rather than once per keyword."
  [^ByteBuffer bb ^clojure.lang.Keyword kw ^CacheState state]
  (if state
    (write-auto-cached-kw bb kw state)
    (write-kw             bb kw)))

(defn write-str*
  "Writes given string, as a dict ref when the given (current) session's
  dict contains it. NB strings get no auto (2nd-occurrence) caching:
  dict hit or plain write, so nothing here mutates session state."
  [^ByteBuffer bb ^String s ^CacheState state]
  (enc/cond
    :if-let
    [didx
     (when state
       (when-let [^SharedDict dict (.-dict state)]
         ;; Length guard skips guaranteed misses, avoiding
         ;; `hashCode` (O(len), uncached for fresh strings)
         (when (<= (.length s) (.-max-str-len dict))
           (.get ^java.util.HashMap (.-str-idxs dict) s))))]
    (write-shared-dict-ref bb (long didx) state) ; Ref to shared dict entry
    :else (write-str bb s)))

;;;;

(extend-protocol IWriteTypedWithMeta
  clojure.lang.IObj ; IMeta => `meta` will work, IObj => `with-meta` will work
  (write-typed-meta [x ^ByteBuffer bb dout_]
    (when-let [m (not-empty (meta x))]
      (write-id  bb sc/id-meta)
      (write-map bb dout_ m :is-metadata))
    (write-typed x bb dout_)))

(defmacro ^:private writer
  "Convenience util / short-hand."
  [atype id & body]
  (let [[opts impl-body] (if (map? (first body)) [(first body) (next body)] [nil body])
        stream-kind (get opts :stream-kind)
        aclass      (if (string? atype) (Class/forName atype) atype)
        x           (with-meta 'x    {:tag atype})
        bb          (with-meta 'bb   {:tag 'ByteBuffer})
        id-form     (when id `(write-id ~'bb ~id))
        freezable?  (if (= atype 'Object) nil true)]

    `(extend ~aclass
       impl/INativeFreezable {:native-freezable? (fn [~x            ] ~freezable?) }
       IStreamKind           {:stream-kind       (fn [~x            ] ~stream-kind)}
       IWriteTypedNoMeta     {:write-typed       (fn [~x ~bb ~'dout_] ~id-form ~@impl-body)})))

(writer nil       sc/id-nil    nil)
(writer (type ()) sc/id-list-0 nil)

(writer Boolean              nil (if (.booleanValue x) (write-id bb sc/id-true) (write-id bb sc/id-false)))
(writer String               nil (write-str* bb x (.get impl/tl:cache)))
(writer clojure.lang.Keyword nil (write-kw*  bb x (.get impl/tl:cache)))
(writer clojure.lang.Symbol  nil (write-sym  bb x))

(writer Character sc/id-char    (.putChar   bb (unchecked-char (int x))))
(writer Byte      sc/id-byte    (.put       bb (unchecked-byte      x)))
(writer Short     sc/id-short   (.putShort  bb (unchecked-short     x)))
(writer Integer   sc/id-integer (.putInt    bb                 (int x)))
(writer Float     sc/id-float   (.putFloat  bb                      x))
(writer Long      nil           (write-long   bb                    x))
(writer Double    nil           (write-double bb                    x))

(writer BigInteger sc/id-biginteger (write-biginteger bb x))
(writer BigDecimal sc/id-bigdec
  (write-biginteger bb (.unscaledValue x))
  (.putInt          bb (.scale         x)))

(writer clojure.lang.BigInt sc/id-bigint (write-biginteger bb (.toBigInteger x)))
(writer clojure.lang.Ratio  sc/id-ratio
  (write-biginteger bb (.numerator   x))
  (write-biginteger bb (.denominator x)))

(writer java.util.Date          sc/id-util-date (.putLong  bb (.getTime  x)))
(writer java.sql.Date           sc/id-sql-date  (.putLong  bb (.getTime  x)))
(when (impl/target-release>= 3100) ; Else written as `java.util.Date`
  (writer java.sql.Timestamp sc/id-sql-timestamp
    (.putLong bb (.getTime  x))
    (.putInt  bb (.getNanos x))))
(writer java.net.URI            sc/id-uri       (write-str bb (.toString x)))
(writer java.util.regex.Pattern sc/id-regex     (write-str bb (.toString x)))
(writer java.util.UUID          sc/id-uuid
  (.putLong bb (.getMostSignificantBits  x))
  (.putLong bb (.getLeastSignificantBits x)))

(writer Cached nil {:stream-kind :cached}
  (let [x-val (.-val x)]
    (if-let [state (.get impl/tl:cache)]
      (write-cached bb dout_ x-val state)
      (write-typed+meta x-val bb dout_))))

(writer "[B"                    nil (write-bytes        bb x))
(writer "[Ljava.lang.Object;"   nil (write-dyn-array-lg bb dout_ x (alength x) sc/id-object-array-lg))

(cond ; String arrays
  (impl/target-release>= 350)
  (writer "[Ljava.lang.String;" nil (write-dyn-array-lg bb dout_ x (alength x) sc/id-string-array-lg))
  :else nil ; Handle via Serializable
  )

(cond ; Numeric arrays
  (impl/target-release>= 370)
  (do
    (writer "[I"    sc/id-int-array-lg (let [alen (alength x)] (bb-writable! bb (+ Integer/BYTES (* alen Integer/BYTES))) (.putInt bb alen) (.put (.asIntBuffer    bb) x) (bb-advance bb (* alen Integer/BYTES))))
    (writer "[J"   sc/id-long-array-lg (let [alen (alength x)] (bb-writable! bb (+ Integer/BYTES (* alen    Long/BYTES))) (.putInt bb alen) (.put (.asLongBuffer   bb) x) (bb-advance bb (* alen    Long/BYTES))))
    (writer "[F"  sc/id-float-array-lg (let [alen (alength x)] (bb-writable! bb (+ Integer/BYTES (* alen   Float/BYTES))) (.putInt bb alen) (.put (.asFloatBuffer  bb) x) (bb-advance bb (* alen   Float/BYTES))))
    (writer "[D" sc/id-double-array-lg (let [alen (alength x)] (bb-writable! bb (+ Integer/BYTES (* alen  Double/BYTES))) (.putInt bb alen) (.put (.asDoubleBuffer bb) x) (bb-advance bb (* alen  Double/BYTES)))))

  (impl/target-release>= 350)
  (do
    (writer "[I" nil (write-dyn-array-lg bb dout_ x (alength x)    sc/id-int-array-lg_))
    (writer "[J" nil (write-dyn-array-lg bb dout_ x (alength x)   sc/id-long-array-lg_))
    (writer "[F" nil (write-dyn-array-lg bb dout_ x (alength x)  sc/id-float-array-lg_))
    (writer "[D" nil (write-dyn-array-lg bb dout_ x (alength x) sc/id-double-array-lg_)))

  :else nil ; Handle via Serializable
  )

(writer clojure.lang.MapEntry sc/id-map-entry {:stream-kind :map-entry}
  (write-typed+meta (key x) bb dout_)
  (write-typed+meta (val x) bb dout_))

(writer clojure.lang.PersistentQueue    nil {:stream-kind :queue}      (write-counted-coll   bb dout_ sc/id-queue-lg      x))
(writer clojure.lang.PersistentTreeSet  nil {:stream-kind :sorted-set} (write-counted-coll   bb dout_ sc/id-sorted-set-lg x))
(writer clojure.lang.PersistentTreeMap  nil {:stream-kind :sorted-map} (write-kvs            bb dout_ sc/id-sorted-map-lg x))
(writer clojure.lang.APersistentVector  nil {:stream-kind :vec}        (write-vec            bb dout_                     x))
(writer clojure.lang.APersistentSet     nil {:stream-kind :set}        (write-set            bb dout_                     x))
(writer clojure.lang.APersistentMap     nil {:stream-kind :map}        (write-map            bb dout_                     x false))
(writer clojure.lang.PersistentList     nil {:stream-kind :list}       (write-counted-coll   bb dout_  sc/id-list-0   sc/id-list-sm   sc/id-list-md sc/id-list-lg x))
(writer clojure.lang.LazySeq            nil (write-uncounted-coll bb dout_ #_sc/id-seq-0  #_sc/id-seq-sm  #_sc/id-seq-md  sc/id-seq-lg x))
(writer clojure.lang.ISeq               nil {:stream-kind :seq}        (write-coll           bb dout_   sc/id-seq-0    sc/id-seq-sm    sc/id-seq-md  sc/id-seq-lg x))
(writer clojure.lang.IRecord            nil
  (if (impl/custom-freezable? x)
    (write-typed-din x (dout_))
    (let [class-name    (.getName (class x)) ; Reflect
          class-name-ba (.getBytes class-name StandardCharsets/UTF_8)
          len           (alength   class-name-ba)]
      (enc/cond
        (impl/sm-count? len) (do (write-id bb sc/id-record-sm) (write-bytes-sm bb class-name-ba))
        (impl/md-count? len) (do (write-id bb sc/id-record-md) (write-bytes-md bb class-name-ba))
        ;; :else             (do (write-id bb sc/id-record-lg) (write-bytes-md bb class-name-ba)) ; Unrealistic
        :else                (truss/ex-info! "Record class name too long" {:name class-name}))

      (write-typed (into {} x) bb dout_))))

(writer clojure.lang.IType nil
  (if (impl/custom-freezable? x)
    (write-typed-din x (dout_))
    (let [c      (class x)
          fields (impl/get-basis-fields c)
          wf     (fn [^java.lang.reflect.Field f] (write-typed+meta (.get f x) bb dout_))]
      (if (impl/target-release>= 370)
        (do ; With field count prefix
          (write-id        bb sc/id-deftype)
          (write-str       bb (.getName c))
          (write-sm-ucount bb (count fields))
          (run! wf fields))
        (do ; Without field count prefix
          (write-id  bb sc/id-deftype_)
          (write-str bb (.getName c))
          (run! wf fields))))))

(enc/compile-if java.time.Instant
  (writer       java.time.Instant sc/id-time-instant
    (.putLong bb (.getEpochSecond x))
    (.putInt  bb (.getNano        x))))

(enc/compile-if java.time.Duration
  (writer       java.time.Duration sc/id-time-duration
    (.putLong bb (.getSeconds x))
    (.putInt  bb (.getNano    x))))

(enc/compile-if java.time.Period
  (writer       java.time.Period sc/id-time-period
    (.putInt bb (.getYears  x))
    (.putInt bb (.getMonths x))
    (.putInt bb (.getDays   x))))

(enc/declare-remote
  ^:dynamic taoensso.nippy/*freeze-fallback*
  ^:dynamic taoensso.nippy/*final-freeze-fallback*)

(writer Object nil
  (impl/when-debug (println (str "freeze-fallback: " (type x))))
  (enc/cond
    (impl/custom-freezable? x)
    (write-typed-din x (dout_))

    :if-let [ff taoensso.nippy/*freeze-fallback*]
    (if-not (identical? ff :write-unfreezable)
      (ff (dout_) x) ; Modern approach with ff
      (or            ; Legacy approach with ff
        (try (write-sz       bb x) (catch BufferOverflowException e (throw e)) (catch Throwable _ nil))
        (try (write-readable bb x) (catch BufferOverflowException e (throw e)) (catch Throwable _ nil))
        (write-typed (impl/wrap-unfreezable x) bb dout_)))

    ;; Without ff
    :let [[r1 e1] (try [(write-sz       bb x)] (catch BufferOverflowException e (throw e)) (catch Throwable t [nil t]))], r1 r1
    :let [[r2 e2] (try [(write-readable bb x)] (catch BufferOverflowException e (throw e)) (catch Throwable t [nil t]))], r2 r2
    :if-let [fff taoensso.nippy/*final-freeze-fallback*] (fff (dout_) x) ; Deprecated
    :else
    (let [t (type x)]
      (truss/ex-info! (str "Failed to freeze type: " t)
        (enc/assoc-some
          {:type   t
           :as-str (impl/try-pr-edn x)}
          {:serializable-error e1
           :readable-error     e2})
        (or e1 e2)))))

;;;; Fast-path guard

(let [samples (mapv second fast-path-writers) ; One per `write-el` fast-path type
      resolve-writers (fn [proto] (mapv #(find-protocol-impl proto %) samples))
      builtin-writers (resolve-writers IWriteTypedNoMeta)
      last_           (volatile! nil)] ; ?[<proto> <result>]

  (defn fast-writers?
    "Returns true iff `write-el`'s fast paths match the effective protocol
    writers. `extend` installs a new protocol map, so the usual case needs
    only an identity check. Called once per collection."
    []
    (let [proto IWriteTypedNoMeta
          last  @last_]
      (if (and last (identical? proto (nth last 0)))
        (nth last 1)
        (let [result (= builtin-writers (resolve-writers proto))]
          ;; Cache proto+result as a PAIR: separate volatiles could be
          ;; interleaved by concurrent `extend`s into a mismatched pair
          (vreset! last_ [proto result])
          result)))))

;;;; Reading

(declare read-typed) ; Main read fn, type determined by prefix

(definterface IByteReader
  ;; Common read interface implemented by both `DataInput` and `ByteBuffer`.
  ;; Uses `definterface` rather than `defprotocol` so the Clojure compiler
  ;; can emit typed invokevirtual/invokeinterface bytecode when the parameter
  ;; has ^IByteReader hint, letting the JIT devirtualize the hot read path.
  (^byte   readByte   [])
  (^short  readShort  [])
  (^int    readInt    [])
  (^long   readLong   [])
  (^float  readFloat  [])
  (^double readDouble [])
  (^char   readChar   [])
  (readFully     [^bytes ba ^int off ^int len])
  (skipBytes     [^int n])
  (toDataInput   [])
  (toInputStream [])
  (toByteBuffer  []))

(declare bb->din)

(deftype ByteBufferReader [^ByteBuffer bb]
  IByteReader
  (readByte      [_] (.get       bb))
  (readShort     [_] (.getShort  bb))
  (readInt       [_] (.getInt    bb))
  (readLong      [_] (.getLong   bb))
  (readFloat     [_] (.getFloat  bb))
  (readDouble    [_] (.getDouble bb))
  (readChar      [_] (.getChar   bb))
  (readFully     [_ ^bytes ba ^int off ^int len] (.get bb ba off len))
  (skipBytes     [_ ^int n] (bb-advance bb n))
  (toDataInput   [_] (bb->din bb))
  (toByteBuffer  [_]          bb)
  (toInputStream [_]
    (proxy [java.io.InputStream] []
      (available [] (.remaining bb))
      (skip [n]
        (let [n (long (min (max (long n) 0) (.remaining bb)))]
          (bb-advance bb n)
          n))

      (read
        ([         ] (if (.hasRemaining bb) (bit-and 0xff (int (.get bb))) -1))
        ([^bytes ba]
         (let [len (alength ba)]
           (cond
             (zero? len)               0
             (not (.hasRemaining bb)) -1
             :else
             (let [n (min len (.remaining bb))]
               (.get bb ba 0 n)
               n))))

        ([^bytes ba off len]
         (let [ba-len (alength ba)]
           (cond
             (or (neg? off) (neg? len) (> off ba-len) (> len (- ba-len off)))
             (throw (IndexOutOfBoundsException.))

             (zero? len)               0
             (not (.hasRemaining bb)) -1
             :else
             (let [n (min len (.remaining bb))]
               (.get bb ba off n)
               n))))))))

(deftype DataInputReader [^DataInput din]
  IByteReader
  (readByte      [_] (.readByte   din))
  (readShort     [_] (.readShort  din))
  (readInt       [_] (.readInt    din))
  (readLong      [_] (.readLong   din))
  (readFloat     [_] (.readFloat  din))
  (readDouble    [_] (.readDouble din))
  (readChar      [_] (.readChar   din))
  (readFully     [_ ^bytes ba ^int off ^int len] (.readFully din ba off len))
  (skipBytes     [_ ^int n] (.skipBytes din n))
  (toDataInput   [_] din)
  (toInputStream [_] din)
  (toByteBuffer  [_] (throw (IllegalArgumentException. (str "DataInputReader cannot be used as ByteBuffer")))))

(defmacro read-sm-ucount [ibr] `(- (int (.readByte  ~ibr)) Byte/MIN_VALUE))
(defmacro read-sm-count  [ibr]    `(int (.readByte  ~ibr)))
(defmacro read-md-count  [ibr]    `(int (.readShort ~ibr)))
(defmacro read-lg-count  [ibr]         `(.readInt   ~ibr))

(defn- ensure-readable-length!
  "Returns given length `n`, or throws `EOFException` if `n` items obviously
  cannot be read from `ibr`. Used to reject malformed length prefixes BEFORE
  they're used to size an allocation.

  `bytes-per-item` is a lower bound on each item's SERIALIZED size (1 for
  type-prefixed items, which always cost >= their type prefix).

  Note that only buffered input has a known remaining length. Stream input
  can be checked only for negative lengths, so a forged positive length may
  still trigger a large allocation there before the underlying stream is
  found to be short.

  Bounding stream input too was considered and intentionally rejected: it'd
  cost extra copying on large reads, and wouldn't make thaw resource-safe
  against hostile input anyway since decompression allocates upstream of
  this check. See commit message for details."
  ^long [^IByteReader ibr ^long n ^long bytes-per-item]
  (when (neg? n)
    (throw (java.io.EOFException. (str "Negative length: " n "."))))
  (when (instance? ByteBufferReader ibr)
    (let [required (* n bytes-per-item)
          remaining (.remaining ^ByteBuffer (.toByteBuffer ibr))]
      (when (> required remaining)
        (throw
          (java.io.EOFException.
            (str "ByteBuffer underflow: need at least " required
              " bytes, have " remaining "."))))))
  n)

(defn- ensure-non-negative-count!
  "Returns given count `n`, or throws `EOFException` if `n` is negative.

  Used on paths that build their result incrementally, so unlike
  `ensure-readable-length!` there's no allocation to guard here. The risk is
  instead that `enc/reduce-n` treats a negative count as zero, so a damaged
  count prefix would otherwise quietly yield an EMPTY coll rather than an error."
  ^long [^long n]
  (if (neg? n)
    (throw (java.io.EOFException. (str "Negative count: " n ".")))
    n))

(declare read-bytes)
(defn    read-bytes-sm* [^IByteReader ibr] (read-bytes ibr (read-sm-ucount ibr)))
(defn    read-bytes-sm  [^IByteReader ibr] (read-bytes ibr (read-sm-count  ibr)))
(defn    read-bytes-md  [^IByteReader ibr] (read-bytes ibr (read-md-count  ibr)))
(defn    read-bytes-lg  [^IByteReader ibr] (read-bytes ibr (read-lg-count  ibr)))
(defn    read-bytes
  ([^IByteReader ibr len]
   (let [len (int (ensure-readable-length! ibr len 1))
         ba  (byte-array  len)]
     (.readFully ibr ba 0 len)
     ba))

  ([^IByteReader ibr]
   (enc/case-eval (int (.readByte ibr))
     sc/id-byte-array-0  (byte-array 0)
     sc/id-byte-array-sm (read-bytes ibr (read-sm-count ibr))
     sc/id-byte-array-md (read-bytes ibr (read-md-count ibr))
     sc/id-byte-array-lg (read-bytes ibr (read-lg-count ibr)))))

(defn read-str-sm* [^IByteReader ibr] (String. ^bytes (read-bytes ibr (read-sm-ucount ibr)) StandardCharsets/UTF_8))
(defn read-str-sm  [^IByteReader ibr] (String. ^bytes (read-bytes ibr (read-sm-count  ibr)) StandardCharsets/UTF_8))
(defn read-str-md  [^IByteReader ibr] (String. ^bytes (read-bytes ibr (read-md-count  ibr)) StandardCharsets/UTF_8))
(defn read-str-lg  [^IByteReader ibr] (String. ^bytes (read-bytes ibr (read-lg-count  ibr)) StandardCharsets/UTF_8))
(defn read-str
  ([^IByteReader ibr len]
   (let [len (int len)]
     (if (instance? ByteBufferReader ibr)
       (let [^ByteBuffer bb (.toByteBuffer ibr)]
         (if (and (.hasArray bb) (<= 0 len (.remaining bb)))
           (let [pos (.position bb)
                 s   (String. ^bytes (.array bb) (+ (.arrayOffset bb) pos) len StandardCharsets/UTF_8)]
             (bb-advance bb len)
             s)
           (String. ^bytes (read-bytes ibr len) StandardCharsets/UTF_8)))
       (do (String. ^bytes (read-bytes ibr len) StandardCharsets/UTF_8)))))

  ([^IByteReader ibr]
   (enc/case-eval (int (.readByte ibr))
     sc/id-str-0   ""
     sc/id-str-sm* (read-str ibr (read-sm-ucount ibr))
     sc/id-str-sm_ (read-str ibr (read-sm-count  ibr))
     sc/id-str-md  (read-str ibr (read-md-count  ibr))
     sc/id-str-lg  (read-str ibr (read-lg-count  ibr)))))

(defn read-biginteger [^IByteReader ibr] (BigInteger. ^bytes (read-bytes ibr (.readInt ibr))))

;;;; Keyword reading

(def ^:private ^:const kw-slash (int \/)) ; 0x2F

(defn- kw-from-bytes
  "Returns `Keyword` decoded from `len` UTF-8 bytes at `off`.
  Splits ns/name on the raw bytes so only the 2 final strings are
  allocated (vs 3 when going via (keyword <string>))."
  ^clojure.lang.Keyword [^bytes arr ^long off ^long len]
  (let [end (+ off len)
        slash
        (loop [idx off]
          (enc/cond
            (>= idx end)                       -1
            (== (int (aget arr idx)) kw-slash) idx
            :else (recur        (unchecked-inc idx))))]

    (if (or (== slash -1) (== len 1)) ; len 1 => the `:/` keyword
      (clojure.lang.Keyword/intern (String. arr (int off) (int len) StandardCharsets/UTF_8))
      (clojure.lang.Keyword/intern
        (String. arr (int  off)                  (int (- slash off))   StandardCharsets/UTF_8)
        (String. arr (int (unchecked-inc slash)) (int (- end slash 1)) StandardCharsets/UTF_8)))))

(defn read-kw
  "Reads a keyword of `len` UTF-8 bytes."
  [^IByteReader ibr ^long len]
  (if-not (instance? ByteBufferReader ibr)
    (keyword (read-str ibr len)) ; Stream input
    (let [^ByteBuffer bb (.toByteBuffer ibr)]
      (if-not (and (.hasArray bb) (<= 0 len (.remaining bb)))
        (keyword (read-str ibr len))
        (let [^bytes arr (.array bb)
              off (+ (.arrayOffset bb) (.position bb))]
          (bb-advance    bb len)
          (kw-from-bytes arr off len))))))

(defmacro ^:private read-dyn-array
  "Reads an array of individually type-prefixed elements."
  [ibr thaw-type array-type array]
  (let [thawed-sym (with-meta 'thawed-sym {:tag thaw-type})
        array-sym  (with-meta 'array-sym  {:tag array-type})]
    `(let [~array-sym ~array]
       (dotimes [idx# (alength ~'array-sym)]
         (let [~thawed-sym (read-typed ~ibr)]
           (aset ~'array-sym idx# ~'thawed-sym)))
       ~'array-sym)))

(defmacro ^:private read-prim-array
  "Reads a primitive array of homogeneous elements."
  [ibr array-type array-fn as-buffer bytes read-el]
  (let [array-sym (with-meta 'array-sym {:tag array-type})]
    `(let [alen#      (read-lg-count ~ibr)
           _#         (ensure-readable-length! ~ibr alen# ~bytes)
           ~array-sym (~array-fn alen#)]
       (if (instance? ByteBufferReader ~ibr) ; Fast bulk read
         (let [^ByteBuffer bb# (.toByteBuffer ~ibr)]
           (.get (~as-buffer bb#) ~'array-sym)
           (bb-advance bb# (* alen# ~bytes)))
         (dotimes [idx# alen#] ; Element-wise read for legacy `DataInput` support
           (aset ~'array-sym idx# (~read-el ~ibr))))
       ~'array-sym)))

(enc/declare-remote ^:dynamic taoensso.nippy/*thaw-xform*)

(let [rf! (fn rf! ([x] (persistent! x)) ([acc x] (conj! acc x)))
      rf* (fn rf* ([x]              x)  ([acc x] (conj  acc x)))]

  (defn read-into [to ^IByteReader ibr ^long n]
    (let [n          (ensure-non-negative-count! n)
          transient? (when (impl/editable? to) (> n 10))]

      (if (and transient? (not taoensso.nippy/*thaw-xform*))
        ;; Common case: loop directly to skip an `rf` + `conj!` call per element
        (loop [idx 0, acc (transient to)]
          (if (< idx n)
            (recur (unchecked-inc idx)
              (.conj ^clojure.lang.ITransientCollection acc (read-typed ibr)))
            (persistent! acc)))

        (let [init (if transient? (transient to) to)
              rf   (if transient? rf! rf*)
              rf   (if-let [xf taoensso.nippy/*thaw-xform*] (impl/xform-rf xf rf) rf)]
          (rf (enc/reduce-n (fn [acc _] (rf acc (read-typed ibr))) init n)))))))

(defn read-vec [^IByteReader ibr ^long n]
  (if (or taoensso.nippy/*thaw-xform* (> n 32))
    (read-into [] ibr n) ; Checks count
    (let [items (object-array (ensure-non-negative-count! n))]
      (loop [idx 0]
        (when (< idx n)
          (aset items idx (read-typed ibr))
          (recur (unchecked-inc-int idx))))
      (clojure.lang.LazilyPersistentVector/createOwning items))))

(defn- read-list-via-array
  "Reads `n` type-prefixed elements into a `PersistentList` via a temporary
  array, avoiding the intermediate vector needed by `read-into`."
  [^IByteReader ibr ^long n]
  (let [items (object-array n)]
    (loop [idx 0]
      (when (< idx n)
        (aset items idx (read-typed ibr))
        (recur (unchecked-inc idx))))

    ;; Cons backwards so that element order matches the stream, and so that
    ;; the result is a `PersistentList` exactly as `(into () ...)` would give
    (loop [idx (unchecked-dec n), acc clojure.lang.PersistentList/EMPTY]
      (if (neg? idx)
        acc
        (recur (unchecked-dec idx)
          (.cons ^clojure.lang.IPersistentCollection acc (aget items idx)))))))

(defn read-list
  "Reads `n` type-prefixed elements as a `PersistentList`.

  `bounded-count?` should be true iff `n` came from a sm/md (byte/short)
  prefix, so is inherently too small to enable an allocation attack. Only
  then may we pre-size an array without first checking readable length."
  [^IByteReader ibr ^long n bounded-count?]
  (enc/cond
    ;; A transducer may filter, expand, carry state, and do completion work,
    ;; so the general (incremental) path is needed to apply it correctly
    taoensso.nippy/*thaw-xform*
    (into () (rseq (read-into [] ibr n)))

    bounded-count?
    (read-list-via-array ibr (ensure-non-negative-count! n))

    (instance? ByteBufferReader ibr)
    (read-list-via-array ibr (long (ensure-readable-length! ibr n 1)))

    ;; Stream input has no known remaining length, so build incrementally
    ;; rather than pre-sizing an array from an unverifiable count
    :else (into () (rseq (read-into [] ibr n)))))

(let [rf1! (fn rf1! ([x] (persistent! x)) ([acc kv ] (assoc! acc (key kv) (val kv))))
      rf2! (fn rf2! ([x] (persistent! x)) ([acc k v] (assoc! acc      k         v)))
      rf1* (fn rf1* ([x]              x)  ([acc kv ] (assoc  acc (key kv) (val kv))))
      rf2* (fn rf2* ([x]              x)  ([acc k v] (assoc  acc      k         v)))]

  (defn read-kvs-into [to ^IByteReader ibr ^long n]
    (let [n          (ensure-non-negative-count! n)
          transient? (when (impl/editable? to) (> n 10))
          init       (if transient? (transient to) to)
          rf1        (if transient? rf1! rf1*)
          rf2        (if transient? rf2! rf2*)]

      (if-let [xf taoensso.nippy/*thaw-xform*]
        (let [rf (impl/xform-rf xf rf1)] (rf (enc/reduce-n (fn [acc _] (rf acc (enc/map-entry (read-typed ibr) (read-typed ibr)))) init n)))
        (let [rf                   rf2 ] (rf (enc/reduce-n (fn [acc _] (rf acc                (read-typed ibr) (read-typed ibr)))  init n)))))))

(defn- read-kvs-via-rt-map [^IByteReader ibr ^long n]
  (let [kvs (object-array (* 2 n))]
    (enc/reduce-n
      (fn [_ idx]
        (let [offset (* 2 idx)]
          (aset kvs      offset  (read-typed ibr))
          (aset kvs (inc offset) (read-typed ibr))))
      nil n)

    (try
      (clojure.lang.RT/map kvs)
      (catch IllegalArgumentException _ ; Duplicate thawed keys: preserve assoc semantics
        (persistent!
          (enc/reduce-n
            (fn [m idx]
              (let [offset (* 2 idx)]
                (assoc! m (aget kvs offset) (aget kvs (inc offset)))))
            (transient {}) n))))))

(defn read-map [^IByteReader ibr ^long n]
  ;; Bound buffering to Clojure v1.13's maximum possible PAM size. The existing
  ;; paths remain faster for tiny maps and avoid temporary arrays for large maps.
  (if (or taoensso.nippy/*thaw-xform* (<= n 10) (> n 64))
    (read-kvs-into {}    ibr n)
    (read-kvs-via-rt-map ibr n)))

(defn read-kvs-depr [to ^IByteReader ibr] (read-kvs-into to ibr (quot (.readInt ibr) 2)))

(enc/declare-remote ^:dynamic taoensso.nippy/*custom-readers*)

(defn read-custom [^IByteReader ibr prefixed? type-id]
  (if-let [custom-reader (get taoensso.nippy/*custom-readers* type-id)]
    (try
      (custom-reader (.toDataInput ibr))
      (catch Exception e
        (truss/ex-info!
          (str "Reader exception for custom type id: " type-id)
          {:type-id type-id, :prefixed? prefixed?} e)))

    (truss/ex-info!
      (str "No reader provided for custom type id: " type-id)
      {:type-id type-id, :prefixed? prefixed?})))

(let [;; Common data classes that are always allowed when contained in an
      ;; allowed object. Hard-coded (not user-configurable) for convenience,
      ;; so we're responsible for keeping these safe: remove or limit entries
      ;; if problems emerge.
      ;;
      ;; Threat model: an attacker that controls the bytes thawed, in an app
      ;; with only the JDK, Clojure, and common libs. Risks that need a rogue
      ;; or app-specific class to already be on the classpath are out of scope
      ;; (e.g. a rogue class named to match a prefix or wildcard below).
      ;;
      ;; Hard rule: thawing must never run code chosen by the input. So NEVER
      ;; add anything that can be invoked (fns, vars, etc.) or that'd call into
      ;; its content when read (Java sorted colls call comparators, etc.). Only
      ;; exception: Java hash colls, which call only the `hashCode`/`equals`/
      ;; `compareTo` of their (checked) content.
      ;;
      ;; Best effort: also exclude classes with a known (not speculative) risk
      ;; from common libs treating them as more than data. So far only
      ;; `java.io.File`: Ring serves the content of a `File` response body.
      support-class?
      (enc/name-filter
        #{"java.lang.Boolean" "java.lang.Character" "java.lang.Byte"  "java.lang.Short"
          "java.lang.Integer" "java.lang.Long"      "java.lang.Float" "java.lang.Double"
          "java.lang.String"  "java.math.BigInteger" "java.math.BigDecimal"
          "java.lang.StackTraceElement" "java.net.URI" "java.util.UUID" "java.util.Date"
          "java.util.regex.Pattern"
          "java.sql.Date" "java.sql.Time" "java.sql.Timestamp"
          "java.time.Ser" "java.time.chrono.Ser" "java.time.zone.Ser" "org.joda.time.*"

          "java.util.ArrayList" "java.util.LinkedList" "java.util.Arrays$ArrayList"
          "java.util.Collections$EmptyList"     "java.util.Collections$UnmodifiableList"
          "java.util.Collections$EmptyMap"      "java.util.Collections$EmptySet"
          "java.util.Collections$SingletonList" "java.util.Collections$SingletonMap"
          "java.util.Collections$SingletonSet"
          "java.util.Collections$UnmodifiableMap" "java.util.Collections$UnmodifiableSet"
          "java.util.Collections$UnmodifiableCollection"
          "java.util.HashMap" "java.util.LinkedHashMap" "java.util.HashSet" "java.util.LinkedHashSet"
          "java.util.CollSer" ; `List/of`, `Map/of`, `Set/of`, etc.
          "java.util.concurrent.atomic.AtomicReference"

          "clojure.lang.Keyword"  "clojure.lang.Symbol" "clojure.lang.BigInt" "clojure.lang.Ratio"
          "clojure.lang.MapEntry" "clojure.lang.RT$DefaultComparator"
          "clojure.lang.APersistentMap"   "clojure.lang.PersistentArrayMap" "clojure.lang.PersistentHashMap"
          "clojure.lang.PersistentTreeMap" "clojure.lang.PersistentStructMap"
          "clojure.lang.APersistentVector" "clojure.lang.PersistentVector"
          "clojure.lang.PersistentHashSet" "clojure.lang.PersistentTreeSet"
          "clojure.lang.PersistentList"    "clojure.lang.PersistentQueue"
          "clojure.lang.LazySeq"     "clojure.lang.Cons"       "clojure.lang.ArraySeq"
          "clojure.lang.ChunkedCons" "clojure.lang.ArrayChunk" "clojure.lang.StringSeq"
          "clojure.lang.LongRange"   "clojure.lang.Range"      "clojure.lang.Repeat"})

      user-allowed? impl/thaw-serializable-allowed?
      disallowed-classes ; Returns nil, or names of classes that need allowing
      (fn [^Class c supers_]
        (let [cn (.getName c)]
          (enc/cond
            ;; Fns can be made to run by data that contains them, and would match
            ;; wildcards like "my.app.*" - so they need an extra explicit opt-in
            (.isAssignableFrom clojure.lang.AFunction c)
            (not-empty
              (cond-> []
                (not (user-allowed? "clojure.lang.AFunction"))        (conj "clojure.lang.AFunction")
                (not (or (user-allowed? cn) (contains? @supers_ cn))) (conj cn)))

            :let [idx      (.indexOf cn "$")
                  outer-cn (when (pos? idx) (subs cn 0 idx))] ; When nested class

            (or
              (.isArray c) ; Elements are checked individually
              (not (.isAssignableFrom java.io.Serializable c)) ; Can't be instantiated
              (contains? @supers_ cn) ; Superclass of allowed class
              (support-class?     cn)
              (.isEnum c)
              (.isAssignableFrom clojure.lang.IRecord c)
              (and
                (.isAssignableFrom Throwable c)
                (or
                  (.startsWith cn "java.")         (.startsWith cn "clojure.lang.")
                  (.startsWith cn "javax.crypto.") (.startsWith cn "javax.net.ssl.")))

              ;; User allowlist checked last so that "allow-and-record" will
              ;; record only the classes that actually need allowing
              (and outer-cn (support-class? outer-cn))
              (user-allowed? cn)
              (and outer-cn (user-allowed?  outer-cn)))
            nil

            :else [cn])))

      prim-classes
      {"boolean" Boolean/TYPE "byte" Byte/TYPE    "short" Short/TYPE   "char"   Character/TYPE
       "int"     Integer/TYPE "long" Long/TYPE    "float" Float/TYPE   "double" Double/TYPE
       "void"    Void/TYPE}]

  (defn- sz-ois
    "Returns an `ObjectInputStream` that can read only classes that are:
      - Allowed by `*thaw-serializable-allowlist*`
      - Superclasses or nested classes of an allowed class
      - Common data: support classes, arrays, enums, records, core exceptions

    Deserializing an object may run code from ANY class named in its stream,
    so each is checked. On reading any other class: adds its name to the
    `disallowed_` set, and has Java skip all objects of that class."
    ^java.io.ObjectInputStream [^java.io.InputStream in disallowed_]
    (let [loader  (.getClassLoader IByteReader) ; As default `resolveClass` for calls from here
          supers_ (volatile! #{})

          ;; Java handles `ClassNotFoundException` by skipping the class's objects
          ;; (without instantiating them) but continuing to read. This lets us
          ;; find ALL the disallowed classes in a stream, rather than just the first.
          implied_ (volatile! #{}) ; Superclasses of disallowed classes
          disallowed!
          (fn [cns ^Class ?c] ; `?c` is nil for proxies
            ;; Don't name classes that'd be allowed by allowing one already named
            (let [implied?
                  (when-let [c ?c]
                    (let [cn  (.getName c)
                          idx (.indexOf cn "$")]
                      (loop [sc (.getSuperclass c)]
                        (when sc
                          (vswap! implied_ conj (.getName sc))
                          (recur (.getSuperclass sc))))
                      (or
                        (contains? @implied_ cn)
                        (and
                          (pos? idx)
                          (contains? @disallowed_ (subs cn 0 idx))
                          (not (.isAssignableFrom clojure.lang.AFunction c))))))]

              (when-not implied? (vswap! disallowed_ into cns))
              (throw
                (ClassNotFoundException.
                  (str "Disallowed by `taoensso.nippy/*thaw-serializable-allowlist*`: " cns)))))]

      (proxy [java.io.ObjectInputStream] [in]
        (resolveClass [^java.io.ObjectStreamClass desc]
          (let [cn (.getName desc)
                ^Class c (or (get prim-classes cn) (Class/forName cn false loader))] ; Doesn't init
            (if-let [cns (disallowed-classes c supers_)]
              (disallowed! cns c)
              (loop [sc (.getSuperclass c)]
                (if sc
                  (do (vswap! supers_ conj (.getName sc)) (recur (.getSuperclass sc)))
                  c)))))

        (resolveProxyClass [interface-names] ; Dynamic proxy (rare), resolve as default would
          (if-let [cns (not-empty (filterv #(not (user-allowed? %)) (cons "java.lang.reflect.Proxy" interface-names)))]
            (disallowed! cns nil)
            (let [ifaces (mapv (fn [cn] (Class/forName cn false loader)) interface-names)
                  non-public
                  (enc/rfirst
                    (fn [^Class c] (not (java.lang.reflect.Modifier/isPublic (.getModifiers c))))
                    ifaces)]

              (java.lang.reflect.Proxy/getProxyClass
                (if non-public (.getClassLoader ^Class non-public) loader)
                (into-array Class ifaces)))))))))

(defn- read-sz!!
  "Reads object using Java `Serializable`, returns object or unthawable.
  Given `disallowed_` volatile set, reads only allowed classes (see `sz-ois`).
  Otherwise reads any class, may be unsafe!"
  [^java.io.InputStream in class-name disallowed_]
  (try
    (let [ois (if disallowed_ (sz-ois in disallowed_) (java.io.ObjectInputStream. in))
          obj (.readObject ^java.io.ObjectInputStream ois)]
      (try
        (cast (Class/forName class-name false (.getClassLoader IByteReader)) obj) ; Doesn't init
        (catch Exception e
          {:nippy/unthawable
           {:type  :serializable
            :cause :exception

            :class-name class-name
            :content    obj
            :exception  e}})))

    (catch Exception e
      {:nippy/unthawable
       {:type  :serializable
        :cause :exception

        :class-name class-name
        :content    nil
        :exception  e}})))

(defonce ^:private sz-warned_ (atom #{})) ; Class names warned about

(defn read-sz [^IByteReader ibr class-name legacy?]
  (let [sz-ba       (when-not legacy? (read-bytes ibr)) ; Legacy has no length prefix
        allowed?    (impl/thaw-serializable-allowed? class-name)
        disallowed_ (volatile! (if allowed? #{} #{class-name}))
        result
        (when allowed?
          (read-sz!!
            (if legacy? (.toInputStream ibr) (ByteArrayInputStream. sz-ba))
            class-name disallowed_))]

    (enc/cond
      :let [disallowed @disallowed_] ; Class name of object and/or of anything in its graph
      (empty? disallowed) result

      legacy? ; No way to skip bytes, so best we can do is throw
      (truss/ex-info!
        "Cannot thaw object: `taoensso.nippy/*thaw-serializable-allowlist*` check failed. This is a security feature. See `*thaw-serializable-allowlist*` docstring or https://github.com/taoensso/nippy/issues/130 for details!"
        {:class-name class-name, :disallowed-class-names disallowed})

      :else
      (do
        ;; Help users notice objects that are quarantined only for their content,
        ;; since these thawed without problem before content was checked
        (let [warned @sz-warned_]
          (when (and allowed? (< (count warned) 100) (not-every? warned disallowed))
            (swap! sz-warned_ into disallowed)
            (binding [*out* *err*]
              (println
                (str "Warning: Nippy quarantined a Serializable object (" (pr-str class-name) ") "
                  "that contains class/es not allowed by `taoensso.nippy/*thaw-serializable-allowlist*`: "
                  (pr-str disallowed) ". See that var's docstring for details. "
                  "Warns once per class.")))))

        {:nippy/unthawable
         {:type  :serializable
          :cause :quarantined

          :class-name             class-name
          :disallowed-class-names disallowed
          :content                sz-ba}}))))

(defn ^:public read-quarantined-serializable-object-unsafe!
  "Given a quarantined Serializable object like
  {:nippy/unthawable {:class-name <> :content <quarantined-ba>}}, reads and
  returns the object WITHOUT regard for `*thaw-serializable-allowlist*`.

  **MAY BE UNSAFE!** Don't call this unless you absolutely trust the payload
  to not contain any malicious code.

  See `*thaw-serializable-allowlist*` for more info."
  [m]
  (when-let [m (get m :nippy/unthawable)]
    (let [{:keys [class-name content]} m]
      (when  (and class-name content)
        (let [sz-ba content]
          (read-sz!! (ByteArrayInputStream. sz-ba) class-name nil))))))

(defn- class-for-name
  "Returns named class iff it implements given interface, otherwise throws.
  Checks before initializing class so that payloads can't run the static
  initializers of arbitrary classes."
  ^Class [^Class interface class-name]
  (let [c (clojure.lang.RT/classForNameNonLoading class-name)]
    (if (.isAssignableFrom interface c)
      c
      (truss/ex-info! "Unexpected class type" {:class-name class-name, :expected interface}))))

(let [class-method-sig (into-array Class [clojure.lang.IPersistentMap])]
  (defn read-record [^IByteReader ibr class-name]
    (let [content (read-typed ibr)]
      (try
        (let [c   (class-for-name clojure.lang.IRecord class-name)
              ctr (.getMethod c "create" class-method-sig)]
          (.invoke ctr c (into-array Object [content])))

        (catch Exception e
          {:nippy/unthawable
           {:type  :record
            :cause :exception
            :class-name class-name
            :content    content
            :exception  e}})))))

(defn- read-deftype-fields ^objects [^IByteReader ibr n]
  (let [vals (object-array n)]
    (dotimes [i n] (aset vals i (read-typed ibr)))
    vals))

(defn read-deftype [^IByteReader ibr class-name legacy?]
  (let [num-fields
        (if legacy?
          ;; No field count in payload so we need the class. Without it there's
          ;; no way to skip the fields, so best we can do is throw.
          (count (impl/get-basis-fields (class-for-name clojure.lang.IType class-name)))
          (read-sm-ucount ibr))

        field-vals (read-deftype-fields ibr num-fields)] ; Always read all fields first

    (try
      (let [c   (class-for-name clojure.lang.IType class-name)
            ctr (aget (.getConstructors c) 0)
            num-fields-exp (count (impl/get-basis-fields c))]

        (if (== num-fields num-fields-exp)
          (.newInstance ^java.lang.reflect.Constructor ctr field-vals)
          {:nippy/unthawable
           {:type       :deftype
            :class-name class-name
            :cause      :field-num-mismatch
            :field-num  {:expected num-fields-exp, :actual num-fields}
            :content    (vec field-vals)}}))

      (catch Exception e ; e.g. class not found, constructor failure
        {:nippy/unthawable
         {:type       :deftype
          :class-name class-name
          :cause      :exception
          :content    (vec field-vals)
          :exception  e}}))))

(enc/declare-remote ^:dynamic taoensso.nippy/*incl-metadata?*)

(defn read-typed
  "Reads one object as type-prefixed bytes from given `IByteReader`."
  [^IByteReader  ibr]
  (let [type-id (int (.readByte ibr))]
    (impl/when-debug (println (str "read-typed: " type-id)))
    (try
      (enc/case-eval type-id

        sc/id-nil               nil
        sc/id-true              true
        sc/id-false             false
        sc/id-meta-protocol-key impl/meta-protocol-key

        sc/id-reader-sm  (impl/read-edn   (read-str ibr (read-sm-count ibr)))
        sc/id-reader-md  (impl/read-edn   (read-str ibr (read-md-count ibr)))
        sc/id-reader-lg  (impl/read-edn   (read-str ibr (read-lg-count ibr)))
        sc/id-reader-lg_ (impl/read-edn   (read-str ibr (read-lg-count ibr)))
        sc/id-record-sm  (read-record ibr (read-str ibr (read-sm-count ibr)))
        sc/id-record-md  (read-record ibr (read-str ibr (read-md-count ibr)))
        sc/id-record-lg_ (read-record ibr (read-str ibr (read-lg-count ibr)))

        sc/id-sz-sm  (read-sz ibr (read-str ibr (read-sm-count ibr)) false)
        sc/id-sz-md  (read-sz ibr (read-str ibr (read-md-count ibr)) false)
        sc/id-sz-sm_ (read-sz ibr (read-str ibr (read-sm-count ibr)) :legacy)
        sc/id-sz-md_ (read-sz ibr (read-str ibr (read-md-count ibr)) :legacy)
        sc/id-sz-lg_ (read-sz ibr (read-str ibr (read-lg-count ibr)) :legacy)

        sc/id-deftype  (read-deftype ibr (read-typed ibr) false)
        sc/id-deftype_ (read-deftype ibr (read-typed ibr) :legacy)
        sc/id-char     (.readChar    ibr)

        sc/id-meta
        (let [m (read-typed ibr) ; Always consume from stream
              x (read-typed ibr)]
          (if-let [m (when taoensso.nippy/*incl-metadata?* (not-empty (dissoc m impl/meta-protocol-key)))]
            (with-meta x m)
            (do        x)))

        sc/id-cached-0  (impl/read-cached read-typed 0 ibr)
        sc/id-cached-1  (impl/read-cached read-typed 1 ibr)
        sc/id-cached-2  (impl/read-cached read-typed 2 ibr)
        sc/id-cached-3  (impl/read-cached read-typed 3 ibr)
        sc/id-cached-4  (impl/read-cached read-typed 4 ibr)
        sc/id-cached-5  (impl/read-cached read-typed 5 ibr)
        sc/id-cached-6  (impl/read-cached read-typed 6 ibr)
        sc/id-cached-7  (impl/read-cached read-typed 7 ibr)
        sc/id-cached-sm (impl/read-cached read-typed (read-sm-count ibr) ibr)
        sc/id-cached-md (impl/read-cached read-typed (read-md-count ibr) ibr)

        sc/id-shared-dict
        (do
          (impl/read-shared-dict-marker! (read-md-count ibr) (.readLong ibr))
          (read-typed ibr))

        sc/id-byte-array-0    (byte-array 0)
        sc/id-byte-array-sm   (read-bytes ibr (read-sm-count ibr))
        sc/id-byte-array-md   (read-bytes ibr (read-md-count ibr))
        sc/id-byte-array-lg   (read-bytes ibr (read-lg-count ibr))

        sc/id-string-array-lg  (read-dyn-array ibr String "[Ljava.lang.String;" (make-array String (ensure-readable-length! ibr (read-lg-count ibr) 1)))
        sc/id-object-array-lg  (read-dyn-array ibr Object "[Ljava.lang.Object;" (object-array      (ensure-readable-length! ibr (read-lg-count ibr) 1)))
        sc/id-int-array-lg_    (read-dyn-array ibr int    "[I"                  (int-array         (ensure-readable-length! ibr (read-lg-count ibr) 1)))
        sc/id-long-array-lg_   (read-dyn-array ibr long   "[J"                  (long-array        (ensure-readable-length! ibr (read-lg-count ibr) 1)))
        sc/id-float-array-lg_  (read-dyn-array ibr float  "[F"                  (float-array       (ensure-readable-length! ibr (read-lg-count ibr) 1)))
        sc/id-double-array-lg_ (read-dyn-array ibr double "[D"                  (double-array      (ensure-readable-length! ibr (read-lg-count ibr) 1)))

        sc/id-int-array-lg     (read-prim-array ibr "[I" int-array    .asIntBuffer    Integer/BYTES .readInt)
        sc/id-long-array-lg    (read-prim-array ibr "[J" long-array   .asLongBuffer      Long/BYTES .readLong)
        sc/id-float-array-lg   (read-prim-array ibr "[F" float-array  .asFloatBuffer    Float/BYTES .readFloat)
        sc/id-double-array-lg  (read-prim-array ibr "[D" double-array .asDoubleBuffer  Double/BYTES .readDouble)

        sc/id-str-0       ""
        sc/id-str-sm*              (read-str ibr (read-sm-ucount ibr))
        sc/id-str-sm_              (read-str ibr (read-sm-count  ibr))
        sc/id-str-md               (read-str ibr (read-md-count  ibr))
        sc/id-str-lg               (read-str ibr (read-lg-count  ibr))

        sc/id-kw-sm       (read-kw ibr (read-sm-count ibr))
        sc/id-kw-md       (read-kw ibr (read-md-count ibr))
        sc/id-kw-md_      (read-kw ibr (read-lg-count ibr))
        sc/id-kw-lg_      (read-kw ibr (read-lg-count ibr))

        sc/id-sym-sm      (symbol  (read-str ibr (read-sm-count ibr)))
        sc/id-sym-md      (symbol  (read-str ibr (read-md-count ibr)))
        sc/id-sym-md_     (symbol  (read-str ibr (read-lg-count ibr)))
        sc/id-sym-lg_     (symbol  (read-str ibr (read-lg-count ibr)))
        sc/id-regex       (re-pattern            (read-typed    ibr))

        sc/id-vec-0       []
        sc/id-vec-2       (read-vec ibr 2)
        sc/id-vec-3       (read-vec ibr 3)
        sc/id-vec-sm*     (read-vec ibr (read-sm-ucount ibr))
        sc/id-vec-sm_     (read-vec ibr (read-sm-count  ibr))
        sc/id-vec-md      (read-vec ibr (read-md-count  ibr))
        sc/id-vec-lg      (read-vec ibr (read-lg-count  ibr))

        sc/id-set-0       #{}
        sc/id-set-sm*     (read-into    #{} ibr (read-sm-ucount ibr))
        sc/id-set-sm_     (read-into    #{} ibr (read-sm-count  ibr))
        sc/id-set-md      (read-into    #{} ibr (read-md-count  ibr))
        sc/id-set-lg      (read-into    #{} ibr (read-lg-count  ibr))

        sc/id-map-0       {}
        sc/id-map-sm*     (read-map ibr (read-sm-ucount ibr))
        sc/id-map-sm_     (read-map ibr (read-sm-count  ibr))
        sc/id-map-md      (read-map ibr (read-md-count  ibr))
        sc/id-map-lg      (read-map ibr (read-lg-count  ibr))
        sc/id-pam-sm*_    (read-map ibr (read-sm-ucount ibr)) ; Retired encoding, see schema

        sc/id-queue-lg      (read-into     clojure.lang.PersistentQueue/EMPTY ibr (read-lg-count ibr))
        sc/id-sorted-set-lg (read-into     (sorted-set)                       ibr (read-lg-count ibr))
        sc/id-sorted-map-lg (read-kvs-into (sorted-map)                       ibr (read-lg-count ibr))

        sc/id-list-0            ()
        sc/id-list-sm     (read-list ibr (read-sm-count ibr) true)
        sc/id-list-md     (read-list ibr (read-md-count ibr) true)
        sc/id-list-lg     (read-list ibr (read-lg-count ibr) false)

        sc/id-seq-0       (lazy-seq nil)
        sc/id-seq-sm      (or (seq (read-into [] ibr (read-sm-count ibr))) (lazy-seq nil))
        sc/id-seq-md      (or (seq (read-into [] ibr (read-md-count ibr))) (lazy-seq nil))
        sc/id-seq-lg      (or (seq (read-into [] ibr (read-lg-count ibr))) (lazy-seq nil))

        sc/id-byte              (.readByte  ibr)
        sc/id-short             (.readShort ibr)
        sc/id-integer           (.readInt   ibr)
        sc/id-long-0      0
        sc/id-long-sm_    (long (.readByte  ibr))
        sc/id-long-md_    (long (.readShort ibr))
        sc/id-long-lg_    (long (.readInt   ibr))
        sc/id-long-xl           (.readLong  ibr)

        sc/id-long-pos-sm    (- (long (.readByte  ibr))    Byte/MIN_VALUE)
        sc/id-long-pos-md    (- (long (.readShort ibr))   Short/MIN_VALUE)
        sc/id-long-pos-lg    (- (long (.readInt   ibr)) Integer/MIN_VALUE)

        sc/id-long-neg-sm (- (- (long (.readByte  ibr))    Byte/MIN_VALUE))
        sc/id-long-neg-md (- (- (long (.readShort ibr))   Short/MIN_VALUE))
        sc/id-long-neg-lg (- (- (long (.readInt   ibr)) Integer/MIN_VALUE))

        sc/id-bigint      (bigint (read-biginteger ibr))
        sc/id-biginteger          (read-biginteger ibr)

        sc/id-float       (.readFloat  ibr)
        sc/id-double-0    0.0
        sc/id-double      (.readDouble ibr)

        sc/id-bigdec      (BigDecimal. ^BigInteger (read-biginteger ibr) (.readInt        ibr))
        sc/id-ratio       (clojure.lang.Ratio.     (read-biginteger ibr) (read-biginteger ibr))

        sc/id-map-entry   (enc/map-entry (read-typed ibr) (read-typed ibr))

        sc/id-util-date   (java.util.Date. (.readLong ibr))
        sc/id-sql-date    (java.sql.Date.  (.readLong ibr))
        sc/id-sql-timestamp (doto (java.sql.Timestamp. (.readLong ibr)) (.setNanos (.readInt ibr)))
        sc/id-uuid        (java.util.UUID. (.readLong ibr) (.readLong ibr))
        sc/id-uri         (java.net.URI.   (read-typed ibr))

        sc/id-prefixed-custom-md (read-custom ibr :prefixed (.readShort ibr))

        sc/id-time-instant
        (let [secs  (.readLong ibr)
              nanos (.readInt  ibr)]

          (enc/compile-if java.time.Instant
            (java.time.Instant/ofEpochSecond secs nanos)
            {:nippy/unthawable
             {:type  :class
              :cause :class-not-found
              :class-name "java.time.Instant"
              :content    {:epoch-second secs :nano nanos}}}))

        sc/id-time-duration
        (let [secs  (.readLong ibr)
              nanos (.readInt  ibr)]

          (enc/compile-if java.time.Duration
            (java.time.Duration/ofSeconds secs nanos)
            {:nippy/unthawable
             {:type       :class
              :cause      :class-not-found
              :class-name "java.time.Duration"
              :content    {:seconds secs :nanos nanos}}}))

        sc/id-time-period
        (let [years  (.readInt ibr)
              months (.readInt ibr)
              days   (.readInt ibr)]

          (enc/compile-if java.time.Period
            (java.time.Period/of years months days)
            {:nippy/unthawable
             {:type       :class
              :cause      :class-not-found
              :class-name "java.time.Period"
              :content    {:years years :months months :days days}}}))

        ;; Deprecated ------------------------------------------------------
        sc/id-boolean_    (not (zero? (int (.readByte ibr))))
        sc/id-sorted-map_ (read-kvs-depr (sorted-map) ibr)
        sc/id-map__       (read-kvs-depr {} ibr)
        sc/id-reader_     (impl/read-edn (.readUTF ^DataInput (.toDataInput ibr)))
        sc/id-str_                       (.readUTF ^DataInput (.toDataInput ibr))
        sc/id-kw_               (keyword (.readUTF ^DataInput (.toDataInput ibr)))
        sc/id-map_
        (apply hash-map
          (enc/repeatedly-into [] (* 2 (.readInt ibr))
            (fn [] (read-typed ibr))))
        ;; -----------------------------------------------------------------

        ;; else
        (if (neg? type-id)
          (read-custom ibr false type-id) ; Unprefixed custom type
          (truss/ex-info!
            (str "Unrecognized type id (" type-id "). Data frozen with newer Nippy version?")
            {:type-id type-id})))

      (catch Throwable t
        (truss/ex-info! (str "Thaw failed against type-id: " type-id)
          {:type-id type-id} t)))))

;;;; ByteBuffer -> DataOutput/Input adapters

(defn- write-modified-utf [^ByteBuffer bb ^String s]
  (let [strlen (.length s)
        utf-len
        (loop [idx 0 utf-len 0]
          (if (< idx strlen)
            (let [c (int (.charAt s idx))]
              (recur
                (inc idx)
                (long
                  (+ (long utf-len)
                     (long
                       (cond
                         (<= 0x0001 c 0x007F) 1
                         (> c 0x07FF)         3
                         :else                2))))))
            utf-len))]

    (when (> ^long utf-len 65535) (throw (java.io.UTFDataFormatException. (str "Encoded string too long: " utf-len " bytes"))))

    (bb-writable! bb (+ 2       ^long utf-len))
    (.putShort         bb (unchecked-short utf-len))
    (loop [idx 0]
      (when (< idx strlen)
        (let [c (int (.charAt s idx))]
          (cond
            (<= 0x0001 c 0x007F) (do (.put bb (unchecked-byte c)) (recur (inc idx)))
            (>         c 0x07FF)
            (do (.put bb (unchecked-byte (bit-or 0xE0          (unsigned-bit-shift-right c 12))))
                (.put bb (unchecked-byte (bit-or 0x80 (bit-and (unsigned-bit-shift-right c  6) 0x3F))))
                (.put bb (unchecked-byte (bit-or 0x80 (bit-and                           c     0x3F))))
                (recur (inc idx)))

            :else
            (do (.put bb (unchecked-byte (bit-or 0xC0 (unsigned-bit-shift-right c 6))))
                (.put bb (unchecked-byte (bit-or 0x80 (bit-and c 0x3F))))
                (recur (inc idx)))))))))

(defn bb->dout
  "Returns a `DataOutput` adapter over given `ByteBuffer`.
  Writes at the buffer's current position and advances it."
  ^DataOutput [^ByteBuffer bb]
  (let [bb (bb-big-endian! bb)]
    (reify DataOutput
      (^void write [_ ^bytes ba]
       (let [len (alength ba)]
         (bb-writable! bb len)
         (.put bb ba 0 len)
         nil))

      (^void write [_ ^bytes ba ^int off ^int len]
       (bb-writable! bb len)
       (.put bb ba off len)
       nil)

      (^void write        [_ ^int     b] (bb-writable! bb 1) (.put       bb (unchecked-byte  b))         nil)
      (^void writeBoolean [_ ^boolean b] (bb-writable! bb 1) (.put       bb (unchecked-byte (if b 1 0))) nil)
      (^void writeByte    [_ ^int     b] (bb-writable! bb 1) (.put       bb (unchecked-byte  b))         nil)
      (^void writeShort   [_ ^int     n] (bb-writable! bb 2) (.putShort  bb (unchecked-short n))         nil)
      (^void writeChar    [_ ^int     c] (bb-writable! bb 2) (.putChar   bb (unchecked-char  c))         nil)
      (^void writeInt     [_ ^int     n] (bb-writable! bb 4) (.putInt    bb n) nil)
      (^void writeLong    [_ ^long    n] (bb-writable! bb 8) (.putLong   bb n) nil)
      (^void writeFloat   [_ ^float   n] (bb-writable! bb 4) (.putFloat  bb n) nil)
      (^void writeDouble  [_ ^double  n] (bb-writable! bb 8) (.putDouble bb n) nil)
      (^void writeUTF     [_ ^String  s] (write-modified-utf bb s) nil)
      (^void writeBytes   [_ ^String  s]
       (let [len (.length s)]
         (bb-writable! bb len)
         (loop [idx 0]
           (when (< idx len)
             (.put bb (unchecked-byte (int (.charAt s idx))))
             (recur (inc idx))))
         nil))

      (^void writeChars [_ ^String s]
       (let [len (.length s)]
         (bb-writable! bb (* 2 len))
         (loop [idx 0]
           (when (< idx len)
             (.putChar bb (.charAt s idx))
             (recur (inc idx))))
         nil)))))

(defn bb->din
  "Returns a `DataInput` adapter over given `ByteBuffer`.
  Reads from the buffer's current position and advances it."
  ^DataInput  [^ByteBuffer bb]
  (let [bb (bb-big-endian! bb)]
    (reify DataInput
      (^void readFully [_ ^bytes ba]
       (let [len (alength ba)]
         (bb-readable! bb len)
         (.get bb ba 0 len)
         nil))

      (^void readFully [_ ^bytes ba ^int off ^int len]
       (bb-readable! bb len)
       (.get bb ba off len)
       nil)

      (^int skipBytes [_ ^int n]
       (let [n       (max n 0)
             skipped (min n (.remaining bb))]
         (bb-advance bb skipped)
         (do            skipped)))

      (^boolean   readBoolean [_] (bb-readable! bb 1) (not (zero?   (int (.get bb)))))
      (^byte         readByte [_] (bb-readable! bb 1)                    (.get bb))
      (^int  readUnsignedByte [_] (bb-readable! bb 1) (bit-and 0xFF (int (.get bb))))

      (^short       readShort [_] (bb-readable! bb 2)                      (.getShort bb))
      (^int readUnsignedShort [_] (bb-readable! bb 2) (bit-and 0xFFFF (int (.getShort bb))))

      (^char     readChar [_] (bb-readable! bb 2) (.getChar   bb))
      (^int       readInt [_] (bb-readable! bb 4) (.getInt    bb))
      (^long     readLong [_] (bb-readable! bb 8) (.getLong   bb))
      (^float   readFloat [_] (bb-readable! bb 4) (.getFloat  bb))
      (^double readDouble [_] (bb-readable! bb 8) (.getDouble bb))

      (^String readUTF  [this] (DataInputStream/readUTF this))
      (^String readLine [_]
       (when (.hasRemaining bb)
         (let [sb (StringBuilder.)]
           (loop []
             (if-not (.hasRemaining bb)
               (.toString sb)
               (let   [b (bit-and 0xFF (int (.get bb)))]
                 (case b
                   10 (.toString sb)
                   13
                   (do
                     (when (and (.hasRemaining bb) (= 10 (bit-and 0xFF (int (.get bb (.position bb))))))
                       (bb-advance bb 1))
                     (.toString sb))

                   ;; else
                   (do (.append sb (char b)) (recur))))))))))))

(def ^:private ^:const max-cached-bb-capacity (* 1024 1024))
(def ^:private ^:const max-bb-capacity
  "Max safe JVM array size, so max serialized size of a single frozen value."
  (- Integer/MAX_VALUE 8))

(defn- grown-bb
  "Returns a new `ByteBuffer` with at least `min-capacity` and double the
  capacity of the given one, capped at `max-bb-capacity`. Throws a clear
  error when already at cap."
  ^ByteBuffer [^ByteBuffer bb ^long min-capacity]
  (let [capacity (long (.capacity bb))]
    (when (>= capacity (long max-bb-capacity))
      (truss/ex-info! "Serialized value too large to freeze"
        {:max-size max-bb-capacity}))

    (ByteBuffer/allocate
      (int (min (long max-bb-capacity)
             (max min-capacity (* 2 capacity)))))))

(let [^ThreadLocal tl:bb    (enc/threadlocal (java.nio.ByteBuffer/allocate 512))
      ^ThreadLocal tl:depth (enc/threadlocal 0)
      copy-bb              (fn [^ByteBuffer bb] (java.util.Arrays/copyOf (.array bb) (.position bb)))
      grow-sentinel        (Object.)]

  ;; @LATER: Consider using a simple pool here, with auto GC

  (defn with-bb
    "Executes `(f bb dout_)` and returns ?ba of bb when `f` returns truthy.
      `bb` ---- Auto-expanding `ByteBuffer`. Will reuse ThreadLocal when possible,
                retaining up to 1 MiB per thread for reuse.
      `dout_` - Call (dout_) to get a `DataOutput` view on `bb`.

    `finalize` is called on the final (settled) `bb` to produce the return
    value, and defaults to copying `bb`'s written bytes to a new ba. Callers
    that only need to consume the bytes (e.g. write them to a `DataOutput`)
    can pass a custom `finalize` to avoid that copy."
    ([          f] (with-bb 512 f))
    ([init-size f] (with-bb init-size f copy-bb))
    ([init-size f finalize]
     (let [init-depth (long (.get      tl:depth))
           state            (.get impl/tl:cache)
           mark       (if state (impl/cache-mark state) 0)]

       (.set tl:depth (inc init-depth))
       (try
         (enc/cond
           (zero? init-depth) ; Unnested call
           (let [^ByteBuffer tl-bb (.get tl:bb)
                 ^ByteBuffer bb
                 (if (>= (.capacity tl-bb) init-size)
                   tl-bb
                   (ByteBuffer/allocate init-size))]
             (when-let [[ba final-bb] (with-bb bb state mark f finalize)]
               (let [^ByteBuffer to-cache
                     (cond
                       (<= (.capacity ^ByteBuffer final-bb) max-cached-bb-capacity) final-bb
                       (<= (.capacity                   bb) max-cached-bb-capacity)       bb
                       :else tl-bb)]

                 (when-not (identical? tl-bb to-cache)
                   (.set tl:bb to-cache)))
               ba))

           :else ; Nested call
           (let [private-bb (ByteBuffer/allocate (max init-size (.capacity ^ByteBuffer (.get tl:bb))))] ; Isolate from parent bb
             (when-let [[ba _bb] (with-bb private-bb state mark f finalize)]
               ba)))

         (catch Throwable t
           ;; Cache entries from the abandoned write would poison later writes
           ;; in a shared (`with-cache`) session
           (when state (impl/cache-restore! state mark))
           (throw t))

         (finally (.set tl:depth init-depth)))))

    ([bb state mark f] (with-bb bb state mark f copy-bb))
    ([bb state mark f finalize]
     (loop [^ByteBuffer bb bb]
       (.clear bb)                                    ; Reset buffer before (re)use
       (.set tl:required-capacity 0)
       (when state (impl/cache-restore! state mark))  ; Reset cache  before (re)use
       (let [dout_  (let [v_ (volatile! nil)] (fn [] (or @v_ (vreset! v_ (bb->dout bb)))))
             write-result
             (try
               (f bb dout_)
               (catch java.nio.BufferOverflowException _ grow-sentinel))]

         (if (identical? write-result grow-sentinel)
           (recur (grown-bb bb (long (.get tl:required-capacity))))
           ;; NB `finalize` runs outside the retry loop: it may write `bb`'s
           ;; bytes onward, and must never run for a write we'll discard
           (if write-result
             [(finalize bb) bb]
             (do
               ;; Written bytes are being discarded, restore cache to match
               (when state (impl/cache-restore! state mark))
               [nil bb]))))))))

;;;; Streaming writes

;; `with-bb` buffers a WHOLE value before writing it, so each value is capped
;; at ~2 GiB and costs heap proportional to its size. That's fine for `freeze`
;; (which needs the full ba anyway), but not `freeze-to-out!`.
;;
;; The writer below restores incremental writing. It streams counted colls
;; element-wise through a small fixed chunk, reusing the SAME leaf writers
;; `freeze` uses, so the two always emit identical bytes. Uncounted colls need
;; their count up-front, so they stay buffered.

(def ^:private ^:const stream-chunk-size (* 64 1024))

(defn- stream-flush!
  "Writes `bb`'s pending bytes onward to `dout`, then clears `bb`."
  [^DataOutput dout ^ByteBuffer bb]
  (let [n (.position bb)]
    (when (pos? n) (.write dout (.array bb) (.arrayOffset bb) n))
    (.clear bb)))

(defn- stream-leaf!
  "Calls `(f x bb dout_)` to write a single value into the current chunk.

  On overflow: discards the value's partial bytes, makes room, and retries.
  Retrying is safe because (a) leaf writers mutate only `bb`'s position and
  contents plus the cache state, both of which we restore, and (b) no
  flush ever happens partway through a leaf, so its bytes are always still
  in the chunk and above `pos`.

  NB `f` takes `x` rather than closing over it, so callers can pass a constant
  fn instead of allocating a closure per value written."
  [^DataOutput dout bb_ dout_ state f x]
  (let [mark (if state (impl/cache-mark state) 0)]
    (loop []
      (let [^ByteBuffer bb @bb_
            pos  (.position bb)
            overflowed?
            (try (f x bb dout_) false
              (catch BufferOverflowException _ true))]

        (when overflowed?
          ;; Capacity needed by the value's failed write, when known (else <= 0)
          (let [needed (- (long (.get tl:required-capacity)) pos)]
            (.set tl:required-capacity 0)
            (.position bb pos)                            ; Discard the value's partial bytes
            (when state (impl/cache-restore! state mark)) ; And any cache entries it made
            (stream-flush! dout bb)                       ; Make room, may suffice
            (when (or (zero? pos) (> needed (.capacity bb)))
              ;; Value alone exceeds chunk, need a bigger one. Sizing to `needed`
              ;; avoids repeatedly re-writing (e.g. re-encoding) a large value.
              (vreset! bb_ (grown-bb bb needed))))
          (recur))))))

;; Constant leaf writers, to avoid allocating a closure per value written
(def ^:private leaf-typed       (fn [x   ^ByteBuffer bb dout_] (write-typed x      bb dout_)))
(def ^:private leaf-map-entry   (fn [_   ^ByteBuffer bb _]     (write-id           bb sc/id-map-entry)))
(def ^:private leaf-queue       (fn [cnt ^ByteBuffer bb _]     (write-id           bb sc/id-queue-lg)      (write-lg-count bb cnt)))
(def ^:private leaf-sorted-set  (fn [cnt ^ByteBuffer bb _]     (write-id           bb sc/id-sorted-set-lg) (write-lg-count bb cnt)))
(def ^:private leaf-sorted-map  (fn [cnt ^ByteBuffer bb _]     (write-id           bb sc/id-sorted-map-lg) (write-lg-count bb cnt)))
(def ^:private leaf-vec-header  (fn [cnt ^ByteBuffer bb _]     (write-coll-header* bb sc/id-vec-0  sc/id-vec-sm*  sc/id-vec-sm_  sc/id-vec-md  sc/id-vec-lg  cnt)))
(def ^:private leaf-set-header  (fn [cnt ^ByteBuffer bb _]     (write-coll-header* bb sc/id-set-0  sc/id-set-sm*  sc/id-set-sm_  sc/id-set-md  sc/id-set-lg  cnt)))
(def ^:private leaf-map-header  (fn [cnt ^ByteBuffer bb _]     (write-coll-header* bb sc/id-map-0  sc/id-map-sm*  sc/id-map-sm_  sc/id-map-md  sc/id-map-lg  cnt)))
(def ^:private leaf-list-header (fn [cnt ^ByteBuffer bb _]     (write-coll-header  bb sc/id-list-0 sc/id-list-sm                 sc/id-list-md sc/id-list-lg cnt)))
(def ^:private leaf-seq-header  (fn [cnt ^ByteBuffer bb _]     (write-coll-header  bb sc/id-seq-0  sc/id-seq-sm                  sc/id-seq-md  sc/id-seq-lg  cnt)))
(def ^:private leaf-meta        (fn [m   ^ByteBuffer bb dout_] (write-id           bb sc/id-meta) (write-map bb dout_ m :is-metadata)))

(declare stream-write+meta!)

(defn- stream-write-typed!
  "Streaming counterpart to `write-typed`."
  [^DataOutput dout bb_ dout_ state x]
  ;; Cheap pre-filter (only colls and `Cached` are ever streamed), then ask
  ;; Clojure which impl it would actually dispatch to. `custom-freezable?`
  ;; types are excluded since `extend-freeze` takes precedence.
  (let [kind
        (when (and
                (or
                  (instance? clojure.lang.IPersistentCollection x)
                  (instance? Cached x))
                (not (impl/custom-freezable? x)))
          (stream-kind x))]

    (if (nil? kind)
      (stream-leaf! dout bb_ dout_ state leaf-typed x)

      (let [el! (fn [el]  (stream-write+meta! dout bb_ dout_ state el))
            hd! (fn [f v] (stream-leaf!       dout bb_ dout_ state f v))
            kv! (fn [k v] (el! k) (el! v))]

        (case kind
          :map-entry (let [^clojure.lang.MapEntry me x]
                       (hd! leaf-map-entry nil) (el! (key me)) (el! (val me)))

          :queue      (do (hd! leaf-queue       (count x)) (run! el! x))
          :sorted-set (do (hd! leaf-sorted-set  (count x)) (run! el! x))
          :sorted-map (do (hd! leaf-sorted-map  (count x)) (enc/run-kv! kv! x))
          :vec        (do (hd! leaf-vec-header  (count x)) (run! el! x))
          :set        (do (hd! leaf-set-header  (count x)) (run! el! x))
          :map        (do (hd! leaf-map-header  (count x)) (enc/run-kv! kv! x))
          :list       (do (hd! leaf-list-header (count x)) (run! el! x))

          ;; Uncounted seqs need their count written up-front, so must be
          ;; buffered in full - exactly as in Nippy <v3.7
          :seq
          (if (counted? x)
            (do (hd! leaf-seq-header (count x)) (run! el! x))
            (stream-leaf! dout bb_ dout_ state leaf-typed x))

          :cached
          (let [x-val (.-val ^Cached x)]
            (if (nil? state)
              ;; No `with-cache` session, so nothing to cache against
              (el! x-val)
              ;; NB the cache id write and its cache mutation happen together
              ;; inside the leaf, so an overflow rolls back both. On retry the
              ;; idx is recomputed identically, so the flag we read here is
              ;; always the successful attempt's.
              (let [write-val?_ (volatile! false)]
                (stream-leaf! dout bb_ dout_ state
                  (fn [_ ^ByteBuffer bb _]
                    (vreset! write-val?_ (write-cached-header! bb x-val state)))
                  nil)
                (when @write-val?_ (el! x-val))))))))))

(defn- stream-write+meta!
  "Streaming counterpart to `write-typed+meta`."
  [^DataOutput dout bb_ dout_ state x]
  (when (instance? clojure.lang.IObj x)
    (when-let [m (when taoensso.nippy/*incl-metadata?* (not-empty (meta x)))]
      (stream-leaf!    dout bb_ dout_ state leaf-meta m)))
  (stream-write-typed! dout bb_ dout_ state x))

;; Chunk is reused between (unnested) calls: `freeze-to-out!` is often called
;; in a tight loop, and a fresh 64 KiB alloc per call dominates its cost for
;; small values. Nested calls take a private chunk, since `extend-freeze` impls
;; may themselves call `freeze-to-out!` (see wiki), which would otherwise clear
;; the chunk out from under the write in progress.
(def ^:private ^ThreadLocal tl:stream-bb    (enc/threadlocal (ByteBuffer/allocate stream-chunk-size)))
(def ^:private ^ThreadLocal tl:stream-depth (enc/threadlocal 0))

(defn write-typed+meta-to-out!
  "Streams given object to given `DataOutput`, holding only a small chunk of
  its serialized bytes in memory at a time.

  Counted colls and `cache`d values stream at every nesting depth, so their
  total serialized size is unbounded. Individual values are still buffered in
  full, so each is capped at ~2 GiB: strings, byte arrays, uncounted/lazy
  seqs, records, deftypes, custom (`extend-freeze`) types, and metadata maps.

  NB writes are NOT atomic: on error `dout` may have received partial bytes.
  A shared `with-cache` session's cache IS restored though, so a failed write
  that flushed nothing (the usual case, since a chunk holds 64 KiB) leaves the
  session fully intact."
  [^DataOutput dout x]
  (let [init-depth (long (.get tl:stream-depth))
        state      (.get impl/tl:cache)
        mark       (if state (impl/cache-mark state) 0)]

    (.set tl:stream-depth (inc init-depth)) ; NB nothing between this and `try`
    (try
      (.set tl:required-capacity 0) ; Clear any stale value, see `stream-leaf!`
      (let [bb_
            (volatile!
              (if (zero? init-depth)
                (doto ^ByteBuffer (.get tl:stream-bb) (.clear))
                (ByteBuffer/allocate stream-chunk-size)))

            ;; `DataOutput` view on the CURRENT chunk, for the rare writers
            ;; that need one. Allocated once per stream, and re-derived if
            ;; the chunk is replaced by a grow.
            v_ (volatile! nil)
            dout_
            (fn []
              (let [bb @bb_, cached @v_]
                (if (and cached (identical? (nth cached 0) bb))
                  (nth cached 1)
                  (let [d (bb->dout bb)] (vreset! v_ [bb d]) d))))]

        (stream-write+meta! dout bb_ dout_ state x)
        (stream-flush! dout ^ByteBuffer @bb_)

        ;; NB only on success: on failure the thread-local still holds a valid
        ;; (bounded) chunk, and the next call will clear it before reuse
        (when (zero? init-depth)
          (let [^ByteBuffer bb @bb_] ; A big leaf may have grown it, don't retain if huge
            (.set tl:stream-bb
              (if (<= (.capacity bb) max-cached-bb-capacity)
                bb
                (ByteBuffer/allocate stream-chunk-size))))))

      (catch Throwable t
        ;; Cache entries from the abandoned write would poison later writes in
        ;; a shared (`with-cache`) session: the next write would emit a bare
        ;; ref to a value whose bytes were never emitted
        (when state (impl/cache-restore! state mark))
        (throw t))

      (finally (.set tl:stream-depth init-depth))))
  nil)

(comment
  (enc/qb 1e6 ; [115.8 125.5]
    (with-bb 512 (fn [_ _] false))
    (with-bb 512 (fn [_ _] true))))
