(ns ^:no-doc taoensso.nippy.encryption
  "Private encryption utils, don't use."
  (:require
   [taoensso.truss        :as truss]
   [taoensso.encore       :as enc]
   [taoensso.nippy.crypto :as crypto]))

(def ^:const standard-header-ids
  "These support `:auto` thaw."
  #{:aes128-cbc-sha512 :aes128-gcm-sha512})

(defprotocol IEncryptor
  (header-id      [encryptor])
  (encrypt ^bytes [encryptor pwd ba])
  (decrypt ^bytes [encryptor pwd ba]))

(defn- throw-destructure-ex [typed-password]
  (truss/ex-info!
    (str "Expected password form: "
      "[<#{:salted :cached}> <password-string>].\n "
      "See `aes128-encryptor` docstring for details!")
    {:given-type (type typed-password)})) ; Not value, keep secrets out of logs, etc.

(defn- destructure-typed-pwd [typed-password]
  (if (vector? typed-password)
    (let [[type password] typed-password]
      (if (#{:salted :cached} type)
        [type password]
        (throw-destructure-ex typed-password)))
    (throw-destructure-ex typed-password)))

(comment (destructure-typed-pwd [:salted "foo"]))

(deftype AES128Encryptor [header-id cipher-kit salted-key-fn cached-key-fn]
  IEncryptor
  (header-id [_] header-id)
  (encrypt   [_ typed-pwd plain-ba]
    (let [[type pwd] (destructure-typed-pwd typed-pwd)
          salt?      (identical? type :salted)
          ?salt-ba   (when salt? (crypto/rand-bytes 16))
          key-ba
          (crypto/take-ba 16 ; 128 bit AES
            (if-let [salt-ba ?salt-ba]
              (salted-key-fn salt-ba pwd)
              (cached-key-fn nil     pwd)))]

      (crypto/encrypt
        {:cipher-kit cipher-kit
         :?salt-ba   ?salt-ba
         :key-ba     key-ba
         :plain-ba   plain-ba})))

  (decrypt [_ typed-pwd enc-ba]
    (let [[type pwd] (destructure-typed-pwd typed-pwd)
          salt?      (identical? type :salted)
          salt->key-fn
          (if salt?
            #(salted-key-fn % pwd)
            #(cached-key-fn % pwd))]

      (crypto/decrypt
        {:cipher-kit   cipher-kit
         :salt-size    (if salt? 16 0)
         :salt->key-fn salt->key-fn
         :enc-ba       enc-ba}))))

(def aes128-gcm-encryptor
  "Default 128bit AES-GCM encryptor with many-round SHA-512 key-gen.

  Password form [:salted \"my-password\"]
  ---------------------------------------
  USE CASE: You want more than a small, finite number of passwords (e.g. each
            item encrypted will use a unique user-provided password).

  IMPLEMENTATION: Uses a relatively cheap key hash, but automatically salts
                  every key.

  PROS: Each key is independent so would need to be attacked independently.
  CONS: Key caching impossible, so there's an inherent trade-off between
        encryption/decryption speed and the difficulty of attacking any
        particular key.

  Slower than `aes128-cached`, and easier to attack any particular key - but
  keys are independent.

  Password form [:cached \"my-password\"]
  ---------------------------------------
  USE CASE: You want only a small, finite number of passwords (e.g. a limited
            number of staff/admins, or you'll be using a single password to
            encrypt many items).

  IMPLEMENTATION: Uses a _very_ expensive (but cached) key hash, and no salt.

  PROS: Great amortized encryption/decryption speed. Expensive key hash makes
        attacking any particular key very difficult.
  CONS: Using a small number of keys for many encrypted items means that if any
        key _is_ somehow compromised, _all_ items encrypted with that key are
        compromised.

  Faster than `aes128-salted`, and harder to attack any particular key - but
  increased danger if a key is somehow compromised."

  (AES128Encryptor. :aes128-gcm-sha512
    crypto/cipher-kit-aes-gcm
    (do           (fn [ salt-ba pwd] (crypto/take-ba 16 (crypto/sha512-key-ba salt-ba pwd (* Short/MAX_VALUE 5)))))
    (enc/fmemoize (fn [_salt-ba pwd] (crypto/take-ba 16 (crypto/sha512-key-ba nil     pwd (* Short/MAX_VALUE 64)))))))

(def aes128-cbc-encryptor
  "Default 128bit AES-CBC encryptor with many-round SHA-512 key-gen.
  See also `aes-128-cbc-encryptor`."
  (AES128Encryptor. :aes128-cbc-sha512
    crypto/cipher-kit-aes-cbc
    (do           (fn [ salt-ba pwd] (crypto/take-ba 16 (crypto/sha512-key-ba salt-ba pwd (* Short/MAX_VALUE 5)))))
    (enc/fmemoize (fn [_salt-ba pwd] (crypto/take-ba 16 (crypto/sha512-key-ba nil     pwd (* Short/MAX_VALUE 64)))))))

(defn get-auto-encryptor [encryptor-id]
  (case encryptor-id
    nil                nil
    :aes128-gcm-sha512 aes128-gcm-encryptor
    :aes128-cbc-sha512 aes128-cbc-encryptor
    :no-header (truss/ex-info! ":auto not supported on headerless data." {})
    :else      (truss/ex-info! ":auto not supported for non-standard encryptors." {})
    (do        (truss/ex-info! (str "Unrecognized :auto encryptor id: " encryptor-id)
                 {:encryptor-id encryptor-id}))))

;;;; Default implementation

(comment
  (def dae aes128-encryptor)
  (def secret-ba (.getBytes "Secret message" "UTF-8"))
  (encrypt dae "p" secret-ba) ; Malformed
  (enc/qb 10
    (encrypt dae [:salted "p"] secret-ba)
    (encrypt dae [:cached "p"] secret-ba))

  (enc/qb 10
    (->> secret-ba
      (encrypt dae [:salted "p"])
      (encrypt dae [:cached "p"])
      (decrypt dae [:cached "p"])
      (decrypt dae [:salted "p"])
      (String.))))
