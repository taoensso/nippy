(ns ^:no-doc taoensso.nippy.crypto
  "Private low-level crypto utils, don't use!!"
  (:refer-clojure :exclude [rand-nth])
  (:require
   [taoensso.truss  :as truss]
   [taoensso.encore :as enc]))

;; Note that AES128 may be preferable to AES256 due to known attack
;; vectors specific to AES256, Ref. <https://goo.gl/qU4CCV>
;;  or for a counter argument, Ref. <https://goo.gl/9LA9Yb>

;;;; Randomness

(do
  (defn rand-nth            [coll]           (nth coll (int (* (.nextDouble   (enc/secure-rng)) (count coll)))))
  (defn rand-bytes  ^bytes  [size] (let [ba (byte-array size)] (.nextBytes    (enc/secure-rng) ba) ba))
  (defn rand-double ^double []                                 (.nextDouble   (enc/secure-rng)))
  (defn rand-gauss  ^double []                                 (.nextGaussian (enc/secure-rng)))
  (defn rand-bool           []                                 (.nextBoolean  (enc/secure-rng)))
  (defn rand-long
    (^long   [ ]                   (.nextLong   (enc/secure-rng)))
    (^long   [n] (long (* (long n) (.nextDouble (enc/secure-rng)))))))

(comment
  (seq (rand-bytes 16))
  (rand-nth [:a :b :c :d])
  (rand-long 100))

;;;; Hashing

(def ^:private tl:sha256-md (enc/threadlocal (java.security.MessageDigest/getInstance "SHA-256")))
(def ^:private tl:sha512-md (enc/threadlocal (java.security.MessageDigest/getInstance "SHA-512")))
(defn  sha256-md ^java.security.MessageDigest [] (.get ^ThreadLocal tl:sha256-md))
(defn  sha512-md ^java.security.MessageDigest [] (.get ^ThreadLocal tl:sha512-md))
(defn  sha256-ba ^bytes [ba] (.digest (sha256-md) ba))
(defn  sha512-ba ^bytes [ba] (.digest (sha512-md) ba))

(enc/compile-if clojure.lang.Murmur3
  (defn murmur3 [^String s] (clojure.lang.Murmur3/hashUnencodedChars s))
  nil)

;;;; Key derivation (salt+password -> key / hash)
;; (fn [salt-ba utf8]) -> bytes

;; (defn  ba->hex [^bytes ba] (org.apache.commons.codec.binary.Hex/encodeHexString ba))
(defn   take-ba ^bytes [n ^bytes ba] (java.util.Arrays/copyOf ba ^int n)) ; Pads if ba too small
(defn  utf8->ba ^bytes [^String s] (.getBytes s "UTF-8"))
(defn- add-salt ^bytes [?salt-ba ba] (if ?salt-ba (enc/ba-concat ?salt-ba ba) ba))
(defn pwd-as-ba ^bytes [utf8-or-ba]
  (enc/cond
    (string?    utf8-or-ba) (utf8->ba utf8-or-ba)
    (enc/bytes? utf8-or-ba)           utf8-or-ba
    :else ; Not value, keep secrets out of logs, etc.
    (truss/ex-info! "Expected password string or byte array" {:given-type (type utf8-or-ba)})))

(comment (seq (pwd-as-ba "foo")))

(defn sha512-key-ba
  "SHA512-based key generator. Good JVM availability without extra dependencies
  (PBKDF2, bcrypt, scrypt, etc.). Decent security when using many rounds."
  (^bytes [?salt-ba utf8-or-ba               ] (sha512-key-ba ?salt-ba utf8-or-ba 163835 #_(* Short/MAX_VALUE 5)))
  (^bytes [?salt-ba utf8-or-ba ^long n-rounds]
   (let [ba (add-salt ?salt-ba (pwd-as-ba utf8-or-ba))
         md (sha512-md)]
     (enc/reduce-n (fn [acc in] (.digest md acc)) ba n-rounds))))

(comment
  (count (seq (sha512-key-ba (utf8->ba "salt") "password" 1)))
  (count (seq (sha512-key-ba nil               "password" 1))))

;;;; Crypto

(defprotocol ICipherKit
  (get-cipher     ^javax.crypto.Cipher [_] "Returns a thread-safe `javax.crypto.Cipher` instance.")
  (get-iv-size                         [_] "Returns necessary iv-ba length.")
  (get-key-spec   ^javax.crypto.spec.SecretKeySpec           [_    ba] "Returns a `javax.crypto.spec.SecretKeySpec`.")
  (get-param-spec ^java.security.spec.AlgorithmParameterSpec [_ iv-ba] "Returns a `java.security.spec.AlgorithmParameters`."))

;; Prefer GCM > CBC, Ref. <https://goo.gl/jpZoj8>
(def ^:private ^ThreadLocal tl:gcm-cipher (enc/threadlocal (javax.crypto.Cipher/getInstance "AES/GCM/NoPadding")))
(def ^:private ^ThreadLocal tl:cbc-cipher (enc/threadlocal (javax.crypto.Cipher/getInstance "AES/CBC/PKCS5Padding")))

(defn gcm-cipher ^javax.crypto.Cipher [] (.get tl:gcm-cipher))
(defn cbc-cipher ^javax.crypto.Cipher [] (.get tl:cbc-cipher))
;
(deftype CipherKit-AES-GCM []
  ICipherKit
  (get-cipher     [_] (gcm-cipher))
  (get-iv-size    [_] 12)
  (get-key-spec   [_    ba] (javax.crypto.spec.SecretKeySpec. ba "AES"))
  (get-param-spec [_ iv-ba] (javax.crypto.spec.GCMParameterSpec. 128 iv-ba)))

(deftype CipherKit-AES-CBC []
  ICipherKit
  (get-cipher     [_] (cbc-cipher))
  (get-iv-size    [_] 16)
  (get-key-spec   [_    ba] (javax.crypto.spec.SecretKeySpec. ba "AES"))
  (get-param-spec [_ iv-ba] (javax.crypto.spec.IvParameterSpec. iv-ba)))

(def cipher-kit-aes-gcm "Default CipherKit for AES GCM" (CipherKit-AES-GCM.))
(def cipher-kit-aes-cbc "Default CipherKit for AES CBC" (CipherKit-AES-CBC.))

;;  Output bytes: [         <iv>            <?salt> <encrypted>]
;; Could also do: [<iv-len> <iv> <salt-len> <?salt> <encrypted>]
(defn encrypt
  [{:keys [cipher-kit ?salt-ba key-ba plain-ba rand-bytes-fn]
    :or   {cipher-kit    cipher-kit-aes-gcm
           rand-bytes-fn rand-bytes}}]

  (let [iv-size     (int (get-iv-size cipher-kit))
        ^bytes iv-ba (rand-bytes-fn iv-size)
        salt-size   (if ?salt-ba (alength ^bytes ?salt-ba) 0)
        prefix-size (+ iv-size salt-size)
        key-spec    (get-key-spec   cipher-kit key-ba)
        param-spec  (get-param-spec cipher-kit iv-ba)
        ^javax.crypto.Cipher cipher (get-cipher cipher-kit)]

    (.init cipher javax.crypto.Cipher/ENCRYPT_MODE key-spec param-spec)
    (let [plain-len (alength ^bytes plain-ba)
          out-ba    (byte-array (+ prefix-size (.getOutputSize cipher plain-len)))
          _         (System/arraycopy iv-ba 0 out-ba 0 iv-size)
          _         (when ?salt-ba (System/arraycopy ?salt-ba 0 out-ba iv-size salt-size))
          enc-len   (.doFinal cipher ^bytes plain-ba 0 plain-len out-ba prefix-size)
          out-len   (+ prefix-size enc-len)]

      (if (== out-len (alength out-ba))
        out-ba
        (java.util.Arrays/copyOf out-ba (int out-len))))))

(comment (encrypt {:?salt-ba nil :key-ba (take-ba 16 (sha512-key-ba nil "pwd")) :plain-ba (utf8->ba "data")}))

(defn decrypt
  [{:keys [cipher-kit salt-size salt->key-fn enc-ba]
    :or   {cipher-kit cipher-kit-aes-gcm}}]
  (let [salt-size   (int salt-size)
        iv-size     (int (get-iv-size cipher-kit))
        prefix-size (+ iv-size salt-size)
        enc-ba-len  (alength ^bytes enc-ba)
        _           (when (< enc-ba-len prefix-size)
                      ;; Guard the prefix reads and `doFinal` length below, which
                      ;; would otherwise fail obscurely (or after a needless key
                      ;; derivation) on truncated input
                      (throw
                        (java.io.EOFException.
                          (str "Encrypted payload too short: need at least "
                            prefix-size " bytes, have " enc-ba-len "."))))

        iv-ba       (java.util.Arrays/copyOf ^bytes enc-ba iv-size)
        salt-ba     (when (pos? salt-size)
                      (java.util.Arrays/copyOfRange ^bytes enc-ba iv-size prefix-size))

        key-ba     (salt->key-fn salt-ba)
        key-spec   (get-key-spec   cipher-kit key-ba)
        param-spec (get-param-spec cipher-kit iv-ba)
        ^javax.crypto.Cipher cipher (get-cipher cipher-kit)]

    (.init cipher javax.crypto.Cipher/DECRYPT_MODE key-spec param-spec)
    (.doFinal cipher ^bytes enc-ba prefix-size (- enc-ba-len prefix-size))))

(comment
  (do
    (defn sha512-k16 [?salt-ba pwd] (take-ba 16 (sha512-key-ba ?salt-ba pwd)))
    (defn roundtrip [kit ?salt-ba key-ba key-fn]
      (let [salt-size (count ?salt-ba)
            encr (encrypt {:cipher-kit kit :?salt-ba ?salt-ba :key-ba key-ba :plain-ba (utf8->ba "data")})
            decr (decrypt {:cipher-kit kit :salt-size salt-size :salt->key-fn key-fn :enc-ba encr})]
        (String. ^bytes decr "UTF-8")))

    [(let [s (rand-bytes 16)] (roundtrip cipher-kit-aes-gcm s (sha512-k16 s "pwd") #(sha512-k16 % "pwd")))
     (let [s             nil] (roundtrip cipher-kit-aes-gcm s (sha512-k16 s "pwd") #(sha512-k16 % "pwd")))
     (let [s (rand-bytes 16)] (roundtrip cipher-kit-aes-cbc s (sha512-k16 s "pwd") #(sha512-k16 % "pwd")))
     (let [s             nil] (roundtrip cipher-kit-aes-cbc s (sha512-k16 s "pwd") #(sha512-k16 % "pwd")))])

  (enc/qb 10
    (let [s (rand-bytes 16)]
      (roundtrip cipher-kit-aes-gcm s (sha512-k16 s "pwd") #(sha512-k16 % "pwd"))))
  ;; 2394.89
  )
