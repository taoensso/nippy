This project uses [**Break Versioning**](https://www.taoensso.com/break-versioning).

---

# `v3.10.1` (2026-12-05)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.10.1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

Trivial **hotfix release** to fix a missing var for Faraday users.

---

# `v3.10.0` (2026-12-02)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.10.0)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This is a **security and maintenance release**, recommended for all users.

Fixes a pair of vulnerabilities, including possible **remote code execution** for users who **thaw bytes that an untrusted party could supply or modify**.

May be **BREAKING** for a small number of users. If you persist Java Serializable objects (especially exceptions), please **thaw representative saved data** with v3.10.0 using your usual [allowlist](https://cljdoc.org/d/com.taoensso/nippy/CURRENT/api/taoensso.nippy#*thaw-serializable-allowlist*) before updating production. See **PLEASE REVIEW** for more.

As always, please **test carefully** before updating against production data and **report any unexpected problems** - thank you! 🙏

Folks that run Nippy at scale or maintain a library that depends on Nippy can [request early notice](https://github.com/taoensso/nippy/security/policy) of future security releases.

My sincere apologies for the vulnerabilities, and for any hassle updating!

\- [Peter Taoussanis](https://www.taoensso.com)

## Rolling updates

Updating Nippy with a **rolling deployment** (>1 coexisting Nippy version)?

Then as always please ensure you **update step by step** (e.g. v3.8 → v3.9 → v3.10) to ensure that any new types have read support fully deployed before corresponding writes might happen.

## Since v3.9.0 (2026-09-06)

### 👉 PLEASE REVIEW

See **linked commit** for important details:

- [mod] [sec] `thaw`: check all Serializable classes \[0d86f0a] ([advisory](https://github.com/taoensso/nippy/security/advisories/GHSA-3j76-gphv-mwch))

### Other breaking

- [mod] Legacy deftype: throw when class missing \[b34860c]

### Other security

- [sec] Records, deftypes: validate classes before use \[13b23eb] ([advisory](https://github.com/taoensso/nippy/security/advisories/GHSA-r257-vm5v-7wqc))
- [sec] `thaw`: keep passwords out of exceptions \[5b920de]

### Misc improvements

- [fix] `*thaw-xform*`: fix early termination \[56545dc]
- [fix] Custom types: throw on keyword id collision \[24a2c0a]
- [fix] Doubles: keep sign of -0.0 \[4890176]
- [fix] Deftypes: keep metadata of field values \[4fba83d]
- [fix] `public-types-spec`: fix payload specs \[7a27d3e]
- [fix] [#192] Tests: relax generative refreeze check \[a29a866]
- [new] `java.sql.Timestamp`: add read support \[741f566]
- [prf] `thaw`: skip copy before LZ4 decompress \[c803f10]
- [prf] `freeze-to-out!`: grow chunk to needed size \[1438339]
- [doc] Wiki: note that sorted colls lose comparator \[167bc55]
- [nop] Schema: reserve type id 127 \[a7d99b3]

### New byte output

v3.10 changes the [byte output](https://github.com/taoensso/nippy#stability-of-byte-output) of `-0.0` doubles, and of deftypes with metadata on their field values.

Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

---

# `v3.9.0` (2026-09-06)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.9.0)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This promotes [v3.9.0-RC1](../../releases/tag/v3.9.0-RC1) to final with a small fix and a few extra optimizations.

**Major performance release**. Includes automatic keyword caching, optional shared dictionaries, and many other optimizations that together yield up to 2x faster performance in several common cases.

As always, please **test carefully** before updating against production data, and **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## BREAKING

Users of low-level `freeze-to-out!`/`freeze-to-bb!` and `thaw-from-in!`/`thaw-from-bb!`, please note:

If your freeze calls are wrapped in `with-cache`, your thaw calls MUST likewise be wrapped
(with matching session boundaries). This has always been true, but is extra important now
that Nippy has automatic keyword caching enabled by default \[03725ac].

## Rolling updates

Updating Nippy with a **rolling deployment** (>1 coexisting Nippy version)?

Then please ensure you update **step by step** (e.g. v3.5 → v3.6 → v3.7) so that read support is fully deployed before the corresponding writes might happen.

Shared dictionaries are opt-in: deploy v3.9 readers with matching dictionaries BEFORE enabling dictionary writes.

## New byte output

v3.9 changes the [byte output](https://github.com/taoensso/nippy#stability-of-byte-output) of several common Nippy data types, including repeated keywords and tightly packed strings, collections, and longs.

Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.9.0-RC1 (2026-08-21)

- [fix] Cache: respect custom freezers \[8f48e3c]
- [prf] Thaw: reduce cache allocations \[67cceaa]
- [prf] Arrays: streamline indexed loops \[4bec13b]
- [prf] Deftypes: streamline field reads \[7d177f3]
- [doc] Benchmarks: update for v3.9.0 \[715f78f]

## Since v3.8.1 (2026-07-28)

- [fix] `write-long`: support `Long/MIN_VALUE` \[2115360]
- [fix] Cache: respect custom freezers \[8f48e3c]
- [new] Add shared dictionaries \[da69caf]
- [new] Update benchmark results \[74eebdc, df391d2]
- [prf] Cache: auto-cache keywords \[03725ac]
- [prf] Freeze: enable tight packing by default \[2705bb1]
- [prf] Freeze: copy-free compression \[e36a2ff]
- [prf] Freeze: fast-path common elements \[bbff6c6]
- [prf] Freeze: streamline common paths \[50a56ac]
- [prf] Freeze: optimize default header copy \[79f17cd]
- [prf] Thaw: reduce cache allocations \[67cceaa]
- [prf] Arrays: streamline indexed loops \[4bec13b]
- [prf] Deftypes: streamline field reads \[7d177f3]
- [prf] Thaw: direct transient loop for `read-into` \[5f05346]
- [prf] Thaw: decode keywords from bytes \[bff8c29]
- [prf] Thaw: build lists directly \[5a417fc]
- [prf] Thaw: decode strings in place \[2ac10be]
- [prf] Thaw: bulk-build short vectors \[7fde2b1]
- [prf] Thaw: avoid header copies \[d119f59]
- [prf] Crypto: reduce buffer copies \[1b62a1d]
- [prf] Cache: use ArrayList for `read-cached` \[ecb1206]
- [prf] Cache: identity maps for keywords \[ac4958e]
- [prf] Cache: use mutable Java state \[eecda2d]
- [doc] Benchmarks: update for v3.9.0 \[715f78f]
- [doc] Update rolling deployment info \[5ea1728]
- [doc] Remove unnecessary details \[97f0252]
- [nop] Bump Encore from v3.169.1 to v3.171.0 \[d44feec]
- [nop] Streaming: simplify dispatch \[86a4c20]

---

# `v3.9.0-RC1` (2026-08-21)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.9.0-RC1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This promotes [v3.9.0-beta1](../../releases/tag/v3.9.0-beta1) to release candidate with no changes.

**Major performance release**. Includes new automatic keyword caching, and many other optimizations that together yield up to 2x faster performance in several common cases.

Intended as a non-breaking release, but touches a lot of core code. As always please **test carefully** before using for anything important, and please **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## Rolling updates

Updating Nippy with a **rolling deployment** (>1 coexisting Nippy version)?

Then please ensure you update **step by step** (e.g. v3.5 → v3.6 → v3.7) so that read support is fully deployed before the corresponding writes might happen.

## New byte output

v3.9 changes the [byte output](https://github.com/taoensso/nippy#stability-of-byte-output) of several common Nippy data types.

Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.9.0-beta1 (2026-08-06)

No changes

## Since v3.8.1 (2026-07-28)

* [fix] `write-long`: support `Long/MIN_VALUE` \[2115360]
* [new] Add shared dictionaries \[da69caf]
* [new] Update benchmark results \[df391d2]
* [prf] Cache: auto-cache keywords \[03725ac]
* [prf] Freeze: enable tight packing by default \[2705bb1]
* [prf] Freeze: copy-free compression \[e36a2ff]
* [prf] Freeze: fast-path common elements \[bbff6c6]
* [prf] Freeze: streamline common paths \[50a56ac]
* [prf] Freeze: optimize default header copy \[79f17cd]
* [prf] Thaw: direct transient loop for `read-into` \[5f05346]
* [prf] Thaw: decode keywords from bytes \[bff8c29]
* [prf] Thaw: build lists directly \[5a417fc]
* [prf] Thaw: decode strings in place \[2ac10be]
* [prf] Thaw: bulk-build short vectors \[7fde2b1]
* [prf] Thaw: avoid header copies \[d119f59]
* [prf] Crypto: reduce buffer copies \[1b62a1d]
* [prf] Cache: use ArrayList for `read-cached` \[ecb1206]
* [prf] Cache: identity maps for keywords \[ac4958e]
* [prf] Cache: use mutable Java state \[eecda2d]

---

# `v3.9.0-beta1` (2026-08-06)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.9.0-beta1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

**BETA**: for early testers only, not yet recommended for production.

**Major performance release**. Includes new automatic keyword caching, and many other optimizations that together yield up to 2x faster performance in several common cases.

Intended as a non-breaking release, but touches a lot of core code. As always please **test carefully** before using for anything important, and please **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## Rolling updates

Updating Nippy with a **rolling deployment** (>1 coexisting Nippy version)?

Then please ensure you update **step by step** (e.g. v3.5 → v3.6 → v3.7) so that read support is fully deployed before the corresponding writes might happen.

## New byte output

v3.9 changes the [byte output](https://github.com/taoensso/nippy#stability-of-byte-output) of several common Nippy data types.

Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.8.1 (2026-07-28)

* [fix] `write-long`: support `Long/MIN_VALUE` \[2115360]
* [new] Add shared dictionaries \[da69caf]
* [new] Update benchmark results \[df391d2]
* [prf] Cache: auto-cache keywords \[03725ac]
* [prf] Freeze: enable tight packing by default \[2705bb1]
* [prf] Freeze: copy-free compression \[e36a2ff]
* [prf] Freeze: fast-path common elements \[bbff6c6]
* [prf] Freeze: streamline common paths \[50a56ac]
* [prf] Freeze: optimize default header copy \[79f17cd]
* [prf] Thaw: direct transient loop for `read-into` \[5f05346]
* [prf] Thaw: decode keywords from bytes \[bff8c29]
* [prf] Thaw: build lists directly \[5a417fc]
* [prf] Thaw: decode strings in place \[2ac10be]
* [prf] Thaw: bulk-build short vectors \[7fde2b1]
* [prf] Thaw: avoid header copies \[d119f59]
* [prf] Crypto: reduce buffer copies \[1b62a1d]
* [prf] Cache: use ArrayList for `read-cached` \[ecb1206]
* [prf] Cache: identity maps for keywords \[ac4958e]
* [prf] Cache: use mutable Java state \[eecda2d]

---

# `v3.8.1` (2026-07-28)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.8.1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

**Hotfix** release, should be a safe update for users on v3.8.0 - but as always please **test carefully** before using in production, and please **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## Since v3.8.0 (2026-07-26)

- [fix] `freeze-to-out!`: restore size-unlimited streaming \[2613609]
- [fix] `with-bb`: cap buffer growth at max array size \[930a3cb]
- [sec] Thaw: validate buffered allocation lengths \[ca0fa4f]
- [fix] Thaw: reject negative collection counts \[b2e16e9]
- [fix] Crypto: reject truncated encrypted payloads \[fe8ab01]
- [fix] `with-cache`: restore outer cache \[c368c4a]
- [fix] `freeze-to-out!`: restore cache on failure \[bb8078b]
- [fix] `freeze-to-bb!`: restore state on failure \[c0b2228]
- [fix] `write-sz`: serialize before writing header \[7bc1e3e]

---

# `v3.7.1` (2026-07-28)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.7.1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

**Hotfix** release, should be a safe update for users on v3.7.0 - but as always please **test carefully** before using in production, and please **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## Since v3.7.0 (2026-07-22)

- [fix] `freeze-to-out!`: restore size-unlimited streaming \[323167c]
- [fix] `with-bb`: cap buffer growth at max array size \[5c6a467]
- [sec] Thaw: validate buffered allocation lengths \[d7f5242]
- [fix] Thaw: reject negative collection counts \[1b89f10]
- [fix] Crypto: reject truncated encrypted payloads \[7d1df89]
- [fix] `with-cache`: restore outer cache \[c2f59b2]
- [fix] `freeze-to-out!`: restore cache on failure \[9f4f311]
- [fix] `freeze-to-bb!`: restore state on failure \[3b7609b]
- [fix] `write-sz`: serialize before writing header \[0ea3733]

---

# `v3.8.0` (2026-07-26)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.8.0)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This promotes [v3.8.0-RC1](../../releases/tag/v3.8.0-RC1) to final with no changes.

Nippy v3.8 enables writing of the faster primitive numeric array and field-counted `deftype` encodings introduced with read support in v3.7.

It should be a safe update for users already on v3.7. As always, please **test carefully** before updating against production data, and **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## 👉 Migration info

When doing a **rolling update** (>1 coexisting version) from Nippy <v3.7, please **FIRST** update to v3.7 **THEN** to v3.8. This allows read support for the new types and encodings to fully roll out BEFORE v3.8 may write them.

## 👉 Change in byte output

v3.8 changes Nippy's default byte output for primitive numeric arrays and `deftype` values. Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.7.0 (2026-07-22)

- [mod] Permanently retire experimental dedicated `PersistentArrayMap` encoding (remains readable) \[9d8580a]
- [mod] Bump default target release from 360 to 370, enabling writes for faster primitive numeric arrays and field-counted `deftype` serialization
- [prf] Bulk-thaw medium generic maps using Clojure's `RT/map` \[f3e8633]
- [dep] Update Encore from v3.161.0 to v3.169.1

---

# `v3.8.0-RC1` (2026-07-22)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.8.0-RC1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This **release candidate** enables writing of the faster primitive numeric array and field-counted `deftype` encodings introduced with read support in v3.7.

It should be a safe update for users already on v3.7. As always, please **test carefully** before updating against production data, and **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## 👉 Migration info

When doing a **rolling update** (>1 coexisting version) from Nippy <v3.7, please **FIRST** update to v3.7 **THEN** to v3.8. This allows read support for the new types and encodings to fully roll out BEFORE v3.8 may write them.

## 👉 Change in byte output

v3.8 changes Nippy's default byte output for primitive numeric arrays and `deftype` values. Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.7.0 (2026-07-22)

- [mod] Permanently retire experimental dedicated `PersistentArrayMap` encoding (remains readable) \[9d8580a]
- [mod] Bump default target release from 360 to 370, enabling writes for faster primitive numeric arrays and field-counted `deftype` serialization
- [prf] Bulk-thaw medium generic maps using Clojure's `RT/map` \[f3e8633]
- [dep] Update Encore from v3.161.0 to v3.169.1

---

# `v3.7.0` (2026-07-22)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.7.0)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This promotes [v3.7.0-RC3](../../releases/tag/v3.7.0-RC3) to final with no changes.

Nippy v3.7 is a **major performance upgrade** that includes a significant refactor of Nippy's internals to switch to a more efficient ByteBuffer implementation that's >20% faster in Nippy's standard benchmarks. Huge thanks to @huahaiy for his excellent work on this release! 🎉

As always, please **test carefully** before updating against production data, and **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## 👉 Migration info

When doing a **rolling update** (>1 coexisting version) from Nippy <v3.6, please **FIRST** update to v3.6 **THEN** to v3.7. This allows read support for new types to fully roll out BEFORE new types may be written.

## 👉 Change in byte output

v3.7 includes a change in Nippy's byte output for **uncounted collections** (mostly lazy seqs). Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.6.2 (2026-04-09)

- [fix] [#190] Read legacy unlength-prefixed Java Serializable data through ByteBuffer thaw paths \[7bd95ea]
- [fix] [#190] Restore `extend-freeze` precedence over inherited native writers \[ad6e211]
- [fix] Bound retained thread-local freeze buffers to 1 MiB \[ee0ea59]
- [fix] [#191] Support Clojure v1.13.0-alpha4 map changes \[d5132bc, 8e705a6]
- [fix] Restore native (non-Serializable) writing of primitive numeric arrays \[800f95b]
- [new] Initial read support for field-counted deftype serialization, including private/mutable fields (writes gated by target release 370) \[b5d803f]
- [new] Faster uncounted coll freezing (new binary output) \[940b40a]
- [new] Initial (read) support for much faster primitive num arrays \[57616cb]
- [new] [#140] [#190] NB Switch to ByteBuffer implementation, including new `freeze-to-bb!` and `thaw-from-bb!` APIs (@huahaiy) \[2c1a487]

---

# `v3.7.0-RC3` (2026-07-16)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.7.0-RC3)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This release candidate fixes two backward-compatibility regressions found after RC2: nested or trailing values after legacy unlength-prefixed Java Serializable data could fail on ByteBuffer thaw paths, and custom `extend-freeze` implementations could be bypassed by inherited native writers. Both regressions were introduced by v3.7 prerelease internals; v3.6 stable is unaffected.

Nippy v3.7 is a **major performance upgrade** that includes a significant refactor of Nippy's internals to switch to a more efficient ByteBuffer implementation that's >20% faster in Nippy's standard benchmarks. Huge thanks to @huahaiy for his excellent work on this release! 🎉

As always, please **test carefully** before updating against production data, and **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## 👉 Migration info

When doing a **rolling update** (>1 coexisting version) from Nippy <v3.6, please **FIRST** update to v3.6 **THEN** to v3.7. This allows read support for new types to fully roll out BEFORE new types may be written.

v3.7 also adds initial read support for retaining `PersistentArrayMap` types. As usual for new Nippy type IDs, writing remains disabled by default until a subsequent release.

## 👉 Change in byte output

v3.7 includes a change in Nippy's byte output for **uncounted collections** (mostly lazy seqs). Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.7.0-RC2 (2026-06-02)

- [fix] [#190] Read legacy unlength-prefixed Java Serializable data through ByteBuffer thaw paths \[7bd95ea]
- [fix] [#190] Restore `extend-freeze` precedence over inherited native writers \[ad6e211]
- [fix] Bound retained thread-local freeze buffers to 1 MiB \[ee0ea59]
- [new] [#191] Initial (read) support for retaining `PersistentArrayMap` types \[7e161f1]
- [fix] [#191] Support Clojure v1.13.0-alpha4 map changes \[d5132bc, 8e705a6]

## Since v3.6.2 (2026-04-09)

- [fix] [#190] Read legacy unlength-prefixed Java Serializable data through ByteBuffer thaw paths \[7bd95ea]
- [fix] [#190] Restore `extend-freeze` precedence over inherited native writers \[ad6e211]
- [fix] Bound retained thread-local freeze buffers to 1 MiB \[ee0ea59]
- [new] [#191] Initial (read) support for retaining `PersistentArrayMap` types \[7e161f1]
- [fix] [#191] Support Clojure v1.13.0-alpha4 map changes \[d5132bc, 8e705a6]
- [fix] Restore native (non-Serializable) writing of primitive numeric arrays \[800f95b]
- [new] Initial read support for field-counted deftype serialization, including private/mutable fields (writes gated by target release 370) \[b5d803f]
- [new] Faster uncounted coll freezing (new binary output) \[940b40a]
- [new] Initial (read) support for much faster primitive num arrays \[57616cb]
- [new] [#140] [#190] NB Switch to ByteBuffer implementation, including new `freeze-to-bb!` and `thaw-from-bb!` APIs (@huahaiy) \[2c1a487]

---

# `v3.7.0-RC2` (2026-06-02)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.7.0-RC2)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

Fixes a regression in v3.7.0-beta1 and v3.7.0-RC1 that could break users who write primitive numeric arrays AND have disabled Java Serializable support.

Nippy v3.7 is a **major performance upgrade** that includes a significant refactor of Nippy's internals to switch to a more efficient ByteBuffer implementation that's >20% faster in Nippy's standard benchmarks. Huge thanks to @huahaiy for his excellent work on this release! 🎉

As always, please **test carefully** before updating against production data, and **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## 👉 Migration info

When doing a **rolling update** (>1 coexisting version) from Nippy <v3.6, please **FIRST** update to v3.6 **THEN** to v3.7. This allows read support for new types to fully roll out BEFORE new types may be written.

## 👉 Change in byte output

v3.7 includes a change in Nippy's byte output for **uncounted collections** (mostly lazy seqs). Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.7.0-RC1 (2026-06-02)

- [fix] Restore native (non-Serializable) writing of primitive numeric arrays \[800f95b]
- [new] Initial (read) support for more robust deftype serialization \[b5d803f]

## Since v3.6.2 (2026-04-09)

- [new] Faster uncounted coll freezing (new binary output) \[940b40a]
- [new] Initial (read) support for much faster primitive num arrays \[57616cb]
- [new] [#140] [#190] NB Switch to ByteBuffer implementation (@huahaiy) \[2c1a487]

---

# `v3.7.0-RC1` (2026-06-02)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.7.0-RC1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This promotes [v3.7.0-beta1](../../releases/tag/v3.7.0-beta1) to release candidate.

Nippy v3.7 is a **major performance upgrade** that includes a significant refactor of Nippy's internals to switch to a more efficient ByteBuffer implementation that's >20% faster in Nippy's standard benchmarks. Huge thanks to @huahaiy for his excellent work on this release! 🎉

As always, please **test carefully** before updating against production data, and **report any unexpected problems** - thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## 👉 Migration info

When doing a **rolling update** (>1 coexisting version) from Nippy <v3.6, please **FIRST** update to v3.6 **THEN** to v3.7. This allows read support for new types to fully roll out BEFORE new types may be written.

## 👉 Change in byte output

This release includes a change in Nippy's byte output for **uncounted collections** (mostly lazy seqs). Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.7.0-beta1 (2026-04-21)

- [fix] New primitive num arrays readable via `thaw-from-in!` \[1806c92]

## Since v3.6.2 (2026-04-09)

- [new] Faster uncounted coll freezing (new binary output) \[940b40a]
- [new] Initial (read) support for much faster primitive num arrays \[57616cb]
- [new] [#140] [#190] NB Switch to ByteBuffer implementation (@huahaiy) \[2c1a487]

---

# `v3.7.0-beta1` (2026-04-21)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.7.0-beta1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This is a **major performance upgrade** for **early testers only**!

It includes a significant refactor of Nippy's internals to switch to a more efficient ByteBuffer implementation that's >20% faster in Nippy's standard benchmarks. Huge thanks to @huahaiy for his excellent work on this release! 🎉

Please **test carefully** and report any unexpected problems, thank you! 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

## 👉 Migration info

When doing a **rolling update** (>1 coexisting version) from Nippy <v3.6, please **FIRST** update to v3.6 **THEN** to v3.7. This allows read support for new types to fully roll out BEFORE new types may be written.

## 👉 Change in byte output

This release includes a change in Nippy's byte output for **uncounted collections** (mostly lazy seqs). Almost no one should care about this, but mentioning for the tiny minority of users that depend on Nippy's byte output remaining stable.

## Since v3.6.2 (2026-04-09)

- [new] Faster uncounted coll freezing (new binary output) \[940b40a]
- [new] Initial (read) support for MUCh faster primitive num arrays \[57616cb]
- [new] [#140] [#190] NB Switch to ByteBuffer implementation (@huahaiy) \[2c1a487]

---

# `v3.6.2` (2026-04-09)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.6.2)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This is a minor **hotfix release** that updates dependencies.

It resolves a [security vulnerability](https://github.com/airlift/aircompressor/security/advisories/GHSA-vx9q-rhv9-3jvg) in [the library](https://github.com/airlift/aircompressor) Nippy uses for compression. The vulnerability should [NOT be a concern](https://github.com/taoensso/nippy/issues/188#issuecomment-3719667450) for Nippy users, but it's anyway nice to avoid possible automated warnings, etc.

This should be a **safe update** for everyone on v3.6.0.

---

# `v3.6.0` (2025-06-17)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.6.0)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This is a minor **feature release** that adds freeze support for some new types.

## Migration info

👉 If doing a **rolling update** (>1 coexisting version) from Nippy < `v3.5.0`, please **FIRST** update to `v3.5.x` **THEN** to `v3.6.x`. (v3.5 adds thaw support for new types frozen by v3.6).

No changes to API or [byte output](https://github.com/taoensso/nippy/wiki/2-Operational-considerations#stability-of-byte-output).

As always:

- Please **ensure adequate testing** before updating against production data!
- Please report any unexpected problems 🙏
- See [operational considerations](https://github.com/taoensso/nippy/wiki/2-Operational-considerations) for info on data longevity, rolling updates, etc.

## Since `v3.5.0` (2025-04-15)

- \[new] [#178] Add freeze support for native arrays: strings, longs, ints, doubles, floats

---

# `v3.5.0` (2025-04-15)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.5.0)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This is a **general maintenance release** focused on updating dependencies and laying groundwork (thaw support) for new array types coming in Nippy v3.6.

It **drops support for Clojure v1.9** but should otherwise be a safe update from (at least) all recent versions of Nippy.

## Since `v3.5.0-RC1` (2024-10-28)

- **\[mod]** Drop official Clojure v1.9 support \[da57206]
- \[new] Add string array type to default [thaw-serializable-allowlist](https://cljdoc.org/d/com.taoensso/nippy/CURRENT/api/taoensso.nippy#*thaw-serializable-allowlist*) \[bfba594]
- \[new] Use [Truss exceptions](https://cljdoc.org/d/com.taoensso/truss/CURRENT/api/taoensso.truss#ex-info) on errors \[8d62dc2]
- \[new] [#184] Incl. cause on non-native freeze failures \[8d10765]
- \[doc] Clarify `*freeze-fallback*` docstring \[1026ea0]

## Since `v3.4.2` (2024-05-26)

- **\[mod]** Drop official Clojure v1.9 support \[da57206]
- \[new] Add string array type to default [thaw-serializable-allowlist](https://cljdoc.org/d/com.taoensso/nippy/CURRENT/api/taoensso.nippy#*thaw-serializable-allowlist*) \[bfba594]
- \[new] Use [Truss exceptions](https://cljdoc.org/d/com.taoensso/truss/CURRENT/api/taoensso.truss#ex-info) on errors \[8d62dc2]
- \[new] [#184] Incl. cause on non-native freeze failures \[8d10765]
- \[new] [#175] Mark [cache](https://cljdoc.org/d/com.taoensso/nippy/CURRENT/api/taoensso.nippy#cache) feature as stable \[b217db5]
- \[new] [#178] Add thaw support for native arrays: strings, longs, ints, doubles, floats
- \[doc] Clarify `*freeze-fallback*` docstring \[1026ea0]

## Migration info

| Updating from Nippy       | Changes to API? | Changes to [byte output](https://github.com/taoensso/nippy/wiki/2-Operational-considerations#stability-of-byte-output)? | Rolling update sequence [1] |
| :------------------------ | :-------------- | :---------------------------------------------------------------------------------------------------------------------- | :-------------------------- |
| `v3.5.0-RC1` (2024-10-28) | -               | -                                                                                                                       | -                           |
| `v3.4.2` (2024-05-26)     | -               | -                                                                                                                       | -                           |
| `v3.4.1` (2024-05-02)     | -               | -                                                                                                                       | -                           |
| `v3.4.0` (2024-04-30)     | -               | **Yes**                                                                                                                 | -                           |
| `v3.3.0` (2023-10-11)     | -               | -                                                                                                                       | -                           |
| `v3.2.0` (2022-07-18)     | -               | -                                                                                                                       | -                           |
| `v3.1.3` (2022-06-23)     | -               | -                                                                                                                       | -                           |

> [1] Relevant only when Nippy introduces support for new types **AND** you plan to update Nippy with a **rolling update** (coexisting new and old versions).

If updating from older versions of Nippy, please see the relevant release notes.

As always:

- See [operational considerations](https://github.com/taoensso/nippy/wiki/2-Operational-considerations) for info on: **data compatibility**, **rolling updates**, **rollback support**, etc.
- It's always a good idea to **ensure adequate testing** in your environment before updating against production data!
- **Please report any unexpected problems** 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

---

# `v3.5.0-RC1` (2024-10-28)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.5.0-RC1)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

This is a **non-breaking maintenance release** that updates dependencies and includes thaw support for more native array types to be introduced in a future v3.6 release.

It should be safe to update from (at least) all recent versions of Nippy.

| Updating from Nippy   | Changes to API? | Changes to [byte output](https://github.com/taoensso/nippy/wiki/2-Operational-considerations#stability-of-byte-output)? | Rolling update sequence [1] |
| :-------------------- | :-------------- | :---------------------------------------------------------------------------------------------------------------------- | :-------------------------- |
| `v3.4.2` (2024-05-26) | -               | -                                                                                                                       | -                           |
| `v3.4.1` (2024-05-02) | -               | -                                                                                                                       | -                           |
| `v3.4.0` (2024-04-30) | -               | Yes                                                                                                                     | -                           |
| `v3.3.0` (2023-10-11) | -               | -                                                                                                                       | -                           |
| `v3.2.0` (2022-07-18) | -               | -                                                                                                                       | -                           |
| `v3.1.3` (2022-06-23) | -               | -                                                                                                                       | -                           |

> [1] Relevant only when introducing support for new types, and for users that do rolling updates

If updating from older versions of Nippy, please see the relevant release notes.

As always:

- See [operational considerations](https://github.com/taoensso/nippy/wiki/2-Operational-considerations) for info on: **data compatibility**, **rolling updates**, **rollback support**, etc.
- It's always a good idea to **ensure adequate testing** in your environment before updating against production data!
- **Please report any unexpected problems** 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

---

# `v3.4.2` (2024-05-26)

- **Dependency**: [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.4.2)
- **Versioning**: [Break Versioning](https://www.taoensso.com/break-versioning)

⚠️ This release addresses a [**security vulnerability**](https://github.com/taoensso/nippy/security/advisories/GHSA-vw78-267v-588h) in Nippy's upstream compression library and is **recommended for all existing users**.

It should be a **straight-forward and non-breaking update** for almost everyone:

| Updating from Nippy   | Changes to API? | Changes to [byte output](https://github.com/taoensso/nippy/wiki/2-Operational-considerations#stability-of-byte-output)? | Rolling update sequence [1] |
| :-------------------- | :-------------- | :---------------------------------------------------------------------------------------------------------------------- | :-------------------------- |
| `v3.4.1` (2024-05-02) | -               | -                                                                                                                       | -                           |
| `v3.4.0` (2024-04-30) | -               | Yes                                                                                                                     | -                           |
| `v3.3.0` (2023-10-11) | -               | -                                                                                                                       | -                           |
| `v3.2.0` (2022-07-18) | -               | -                                                                                                                       | -                           |
| `v3.1.3` (2022-06-23) | -               | -                                                                                                                       | -                           |

> [1] Relevant only when introducing support for new types, and for users that do rolling updates

If updating from older versions of Nippy, please see the relevant release notes.

As always:

- See [operational considerations](https://github.com/taoensso/nippy/wiki/2-Operational-considerations) for info on: **data compatibility**, **rolling updates**, **rollback support**, etc.
- It's always a good idea to **ensure adequate testing** in your environment before updating against production data!
- **Please report any unexpected problems** 🙏

\- [Peter Taoussanis](https://www.taoensso.com)

---

# `v3.4.1` (2024-05-02)

> **Dep**: Nippy is [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.4.1).  
> **Versioning**: Nippy uses [Break Versioning](https://www.taoensso.com/break-versioning).

Like [`v3.4.0`](https://github.com/taoensso/nippy/releases/tag/v3.4.0) but introduces an internal mechanism to help make it easier for some users that do **rolling updates** from earlier versions of Nippy.

Still, the usual warning applies: data **frozen by Nippy version X** should ideally be **thawed by version >= X**, otherwise you run the risk of the thaw throwing when unfamiliar types are encountered. Please note that this can affect **rolling updates**, and can limit your ability to **revert a Nippy update**. Please ensure adequate testing in your environment before updating against production data!

\- [Peter Taoussanis](https://www.taoensso.com)

## Changes since `v3.4.0`

* [mod]  Due to some internal format changes, Nippy `v3.4.1` may produce **different serialized output** to `v3.4.0` and earlier versions of Nippy. Most users won't care about this, but you could be affected if you depend on specific serialized byte values (for example by comparing serialized output between different versions of Nippy).

---

# `v3.4.0` (2024-04-30)

> **Dep**: Nippy is [on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.4.0).  
> **Versioning**: Nippy uses [Break Versioning](https://www.taoensso.com/break-versioning).

This is a non-breaking **feature and maintenance** release and should be a safe update for existing users. But as always, please **test carefully and report any unexpected problems**, thank you! 🙏

**IMPORTANT**: data **frozen by Nippy version X** should always be **thawed by version >= X**, otherwise you run the risk of the thaw throwing when encountering unfamiliar types. Please note that this can affect **rolling updates**, and can limit your ability to **revert a Nippy update**. Please ensure adequate testing in your environment before updating against production data.

\- [Peter Taoussanis](https://www.taoensso.com)

## Changes since `v3.3.0` (2023-10-11)

* 82a050b [mod] Don't attach empty metadata (meta will now be `nil` rather than `{}`)

## Fixes since `v3.3.0` (2023-10-11)

* 92c4a83 [fix] Broken `*final-freeze-fallback*` default val

## New since `v3.3.0` (2023-10-11)

* fb6f75e [new] Smarter, faster, protocol-based `freezable?` util
* 6ad5aeb [new] Add `:zstd` compressor, new compressor backend
* 9db09e1 [new] [#163] Track serialized output in tests
* dcc6b08 [new] [#164] Update benchmarks
* f3ff7ae [new] Add native `MapEntry` freezer
* 37cf415 [new] [#171] Auto strip metadata protocol extensions
* Misc internal improvements

## Everything since `v3.4.0-RC3` (2024-04-10)

* Update dependencies

---

# `v3.4.0-RC3` (2024-04-10)

> 📦 [Available on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.4.0-RC3), this project uses [Break Versioning](https://www.taoensso.com/break-versioning).

This is a non-breaking **feature and maintenance** pre-release.  
Please **test carefully and report any unexpected problems**, thank you! 🙏

## New since `v3.3.0`

* fb6f75e [new] Smarter, faster, protocol-based `freezable?` util
* 6ad5aeb [new] Add `:zstd` compressor, new compressor backend
* 9db09e1 [new] [#163] Track serialized output in tests
* dcc6b08 [new] [#164] Update benchmarks
* f3ff7ae [new] Add native `MapEntry` freezer
* 37cf415 [new] [#171] Auto strip metadata protocol extensions
* Misc internal improvements

## Everything since `v3.4.0-RC2`

* 82a050b [mod] Don't attach empty metadata
* 92c4a83 [fix] Broken `*final-freeze-fallback*` default val
* 37cf415 [new] [#171] Auto strip metadata protocol extensions
* Update dependencies


# `v3.4.0-RC2` (2024-02-26)

> 📦 [Available on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.4.0-RC2), this project uses [Break Versioning](https://www.taoensso.com/break-versioning).

This is a non-breaking **feature and maintenance** pre-release.  
Please **test carefully and report any unexpected problems**, thank you! 🙏

## New since `v3.3.0`

* fb6f75e [new] Smarter, faster, protocol-based `freezable?` util
* 6ad5aeb [new] Add `:zstd` compressor, new compressor backend
* 9db09e1 [new] [#163] Track serialized output in tests
* dcc6b08 [new] [#164] Update benchmarks
* f3ff7ae [new] Add native `MapEntry` freezer
* Misc internal improvements

## Everything since `v3.4.0-RC1`

* cb5b7cf [fix] [#169] Can't auto-identify `:zstd` compressor when decompressing
* cb0b871 Revert [mod] 578c585 (upstream fix now available)
* Update dependencies

---

# `v3.4.0-RC1` (2024-02-06)

> 📦 [Available on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.4.0-RC1), this project uses [Break Versioning](https://www.taoensso.com/break-versioning).

This is a non-breaking **feature and maintenance** pre-release.  
Please **test carefully and report any unexpected problems**, thank you! 🙏

## Changes since `v3.3.0`

* 578c585 [mod] Remove `nippy/snappy-compressor`

## New since `v3.3.0`

* fb6f75e [new] Smarter, faster, protocol-based `freezable?` util
* 6ad5aeb [new] Add `:zstd` compressor, new compressor backend
* 9db09e1 [new] [#163] Track serialized output in tests
* dcc6b08 [new] [#164] Update benchmarks
* f3ff7ae [new] Add native `MapEntry` freezer
* Misc internal improvements

---

# `v3.3.0` (2023-10-11)

> 📦 [Available on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.3.3), this project uses [Break Versioning](https://www.taoensso.com/break-versioning).

Identical to `v3.3.0-RC2`.

This is a non-breaking **feature and maintenance** release.  
Please test carefully and report any unexpected problems, thank you! 🙏

## Changes since `v3.2.0`

* [mod] Due to micro-optimizations of some elementary types, Nippy v3.3 may produce **different serialized output** to earlier versions of Nippy. Most users won't care about this, but you could be affected if you depend on specific serialized byte values (for example by comparing serialized output between different versions of Nippy).

## Fixes since `v3.2.0`

* fa1cc66 [fix] [#143] Don't freeze meta info for types that don't support `with-meta`

## New since `v3.2.0`

* 89f98b4 [new] [#153] PoC: transducer support on thaw
* 60bc4e9 [new] [Storage efficiency] PoC: unsigned counts for small core colls
* 0a9d670 [new] [Storage efficiency] PoC: separate signed long types
* 8778fa4 [new] Include `:bindings` in ex-data of thaw failures
* aba153e [new] [#159] Add native impln for `java.sql.Date` (@philomates)
* d8b1825 [new] [#158] Add `java.lang.ClassCastException` to default thaw allow list (@carlosgeos)
* 8b7186a [new] Update [benchmark results](https://github.com/taoensso/nippy#performance)
* 3ac06b6 [new] Refactor tools ns, embed dynamic `*freeze-opts*` in wrappers
* 129ce95 [new] [#151] [#140] Add experimental `public-types-spec`

## Other improvements since `v3.2.0`

* Improved some docstrings
* Improved generative unit tests
* Updated internal dependencies

---

# `v3.4.0-beta1` (2023-09-26)

> 📦 [Available on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.4.0-beta1)

This is a non-breaking **feature** pre-release.  
Please **test carefully and report any unexpected problems**, thank you! 🙏

## New since `v3.3.0-RC2`

* 6ad5aeb [new] Add `:zstd` compressor, new (faster) compressor backend, better docstrings
* fb6f75e [new] Smarter, faster, protocol-based `freezable?` util
* f3ff7ae [new] Add native `MapEntry` freezer
* fef079d [new] Add subvec to stress data
* Misc internal improvements

## Other improvements since `v3.3.0-RC2`

* e0cd003 [nop] Update docs
* 99970d5 [nop] Update benchmark results
* bcf7673 [nop] Move benchmarks ns under tests dir

---

# `v3.3.0-RC2` (2023-09-25)

> 📦 [Available on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.3.0-RC2)

Identical to `v3.3.0-RC1` except:

* Improves some docstrings
* Improves generative unit tests
* Updates internal dependencies

If no unexpected problems come up, `v3.3.0` final is planned for release by the end of September.

---

# `v3.3.0-RC1` (2023-08-02)

> 📦 [Available on Clojars](https://clojars.org/com.taoensso/nippy/versions/3.3.0-RC1)

This is a non-breaking **feature and maintenance** pre-release.  
Please **test carefully and report any unexpected problems**, thank you! 🙏

## Fixes since `v3.2.0`

* fa1cc66 [fix] [#143] Don't freeze meta info for types that don't support `with-meta`

## New since `v3.2.0`

* 89f98b4 [new] [#153] PoC: transducer support on thaw
* 60bc4e9 [new] [Storage efficiency] PoC: unsigned counts for small core colls
* 0a9d670 [new] [Storage efficiency] PoC: separate signed long types
* 8778fa4 [new] Include `:bindings` in ex-data of thaw failures
* aba153e [new] [#159] Add native impln for `java.sql.Date` (@philomates)
* d8b1825 [new] [#158] Add `java.lang.ClassCastException` to default thaw allow list (@carlosgeos)
* 8b7186a [new] Update [benchmark results](https://github.com/taoensso/nippy#performance)
* 3ac06b6 [new] Refactor tools ns, embed dynamic `*freeze-opts*` in wrappers
* 129ce95 [new] [#151] [#140] Add experimental `public-types-spec`

---

# `v3.2.0` (2022-07-18)

> Identical to `v3.2.0-RC3` (2022 Jun 27)

```clojure
[com.taoensso/nippy "3.2.0"]
```

> This is a non-breaking maintenance release.  
> See [here](https://github.com/taoensso/encore#recommended-steps-after-any-significant-dependency-update) for recommended steps when updating any Clojure/Script dependencies.

## New since `v3.1.3`

* [#144] [New] Add `org.joda.time.DateTime` to `default-thaw-serializable-allowlist` (@slipset)
* [#146] [New] Add Graal native configurations (@FieryCod)

## Changes since `v3.1.3`

* Bump dependencies, incl. minimum Encore version

## Fixes since `v3.1.1`

* [#89 #150] [Fix] Boxed Booleans incorrectly freezing to primitive `true` (@RolT)
* [#148] [Fix] `tools/freeze` should use `*freeze-opts*` even for unwrapped vals
* [#145] [Fix] Freezing custom types with munged field names

The boxed Boolean bug has been around since the first version of Nippy and is mostly
relevant to users doing Java interop. For more info see: https://github.com/taoensso/nippy/commit/8909a32bdd654a136da385e0e09c9cc44416f964

---

# `v3.2.0-RC3` (2022-06-27)

```clojure
[com.taoensso/nippy "3.2.0-RC3"]
```

> This is a non-breaking maintenance release.  
> See [here](https://github.com/taoensso/encore#recommended-steps-after-any-significant-dependency-update) for recommended steps when updating any Clojure/Script dependencies.

## New since `v3.1.3`

* [#144] [New] Add `org.joda.time.DateTime` to `default-thaw-serializable-allowlist` (@slipset)
* [#146] [New] Add Graal native configurations (@FieryCod)

## Changes since `v3.1.3`

* Bump dependencies, incl. minimum Encore version

## Fixes since `v3.1.1`

* [#89 #150] [Fix] Boxed Booleans incorrectly freezing to primitive `true` (@RolT)
* [#148] [Fix] `tools/freeze` should use `*freeze-opts*` even for unwrapped vals
* [#145] [Fix] Freezing custom types with munged field names

The boxed Boolean bug has been around since the first version of Nippy and is mostly
relevant to users doing Java interop. For more info see: https://github.com/taoensso/nippy/commit/8909a32bdd654a136da385e0e09c9cc44416f964

---

# `v3.2.0-RC2` (2022-06-23)

```clojure
[com.taoensso/nippy "3.2.0-RC2"]
```

> This is a non-breaking maintenance release.  
> See [here](https://github.com/taoensso/encore#recommended-steps-after-any-significant-dependency-update) for recommended steps when updating any Clojure/Script dependencies.

## New since `v3.1.3`

* [#144] [New] Add `org.joda.time.DateTime` to `default-thaw-serializable-allowlist` (@slipset)
* [#146] [New] Add Graal native configurations (@FieryCod)

## Changes since `v3.1.3`

* Bump dependencies, incl. minimum Encore version

## Fixes since `v3.1.1`

* [#148] [Fix] `tools/freeze` should use `*freeze-opts*` even for unwrapped vals
* [#89 #150] [Fix] Boxed Booleans incorrectly freezing to primitive `true` (@RolT)

The boxed Boolean bug has been around since the first version of Nippy and is mostly
relevant to users doing Java interop. For more info see: https://github.com/taoensso/nippy/commit/8909a32bdd654a136da385e0e09c9cc44416f964

---

# `v3.1.3` (2022-06-23)

```clojure
[com.taoensso/nippy "3.1.3"]
```

> This is a non-breaking, bugfix release.  
> See [here](https://github.com/taoensso/encore#recommended-steps-after-any-significant-dependency-update) for recommended steps when updating any Clojure/Script dependencies.

## Fixes since `v3.1.1`

* [#148] [Fix] `tools/freeze` should use `*freeze-opts*` even for unwrapped vals
* [#89 #150] [Fix] Boxed Booleans incorrectly freezing to primitive `true` (@RolT)

The boxed Boolean bug has been around since the first version of Nippy and is mostly
relevant to users doing Java interop. For more info see: https://github.com/taoensso/nippy/commit/8909a32bdd654a136da385e0e09c9cc44416f964

---

# `v3.1.1` (2020-11-18)

```clojure
[com.taoensso/nippy "3.1.1"]
```

> This is a non-breaking, bugfix release. But please note that large keywords or symbols (with >127 characters) frozen with >=`v3.1.1` will need >=`v3.1.1` to thaw.

## Fixes since `v3.1.0`

* Large keywords and symbols (with >127 characters) can now thaw without throwing (@danmason).


[1] Keywords or symbols with >127 characters in their name

---

# `v3.1.0` (2020-11-06)

```clojure
[com.taoensso/nippy "3.1.0"]
```

> This is a non-breaking, minor feature release.

## New since `v3.0.0`

* [#135 #128] Added native `freeze/thaw` support for `java.time` classes on JVM 8+: `Instant`, `Duration`, `Period`.
* [#137] Add `thaw-from-resource` convenience util.
* Add (DEPRECATED) `swap-serializable-whitelist!` for backwards compatibility.

## Changes since `v3.0.0`

* Add several standard `java.time` classes to default `*thaw-serializable-whitelist*`.

---

# `v3.1.0-RC1` (2020-10-24)

```clojure
[com.taoensso/nippy "3.1.0-RC1"]
```

> This is a non-breaking, minor feature release.

## New since `v3.0.0`

* [#135 #128] Added native `freeze/thaw` support for `java.time.Instant` on JVM 8+ (@cnuernber).

---

# `v3.0.0` (2020-09-20)

```clojure
[com.taoensso/nippy "3.0.0"]
```

> This release is focused on smoothing out rough edges left by `CVE-2020-24164` [#130], and to **ease transition** from versions of Nippy < `v2.15.0 final`.

> See [here](https://github.com/taoensso/encore#recommended-steps-after-any-significant-dependency-update) for recommended steps when updating any Clojure/Script dependencies.

Note that there's **separate details** below for upgrading from `v2.15` vs `v2.14`:

## Upgrading from `v2.15` (usually non-breaking)

Usually a non-breaking drop-in replacement, but there's some changes you might like to take advantage of. See [#130] for **detailed upgrade instructions**.

### Changes

  - **[BREAKING]** Bumped minimum Clojure version from `v1.5` to `v1.7`.
  - **[BREAKING]** `:nippy/unthawable` responses now have a standardized form: `{:nippy/unthawable {:type _ :cause _ ...}`. Most folks won't care about this change unless they have code specifically to deal with `:nippy/unthawable` responses.
  - [Deprecated] `*serializable-whitelist*` has been split into two separate vars: `*freeze-serializable-allowlist*`, `*thaw-serializable-allowlist`*. See [#130] for details.
  - By default, `freeze` now **allows** the use of Java's Serializable for **any** class. `thaw` continues to be restrictive by default, and will quarantine any objects not on the class allowlist. See [#130] for details.

### New

  - [#122] Option to disable freezing and/or thawing of metadata.
  - `freeze` and `thaw` now support opts: `:serializable-allowlist`, `:incl-metadata?`.
  - New `read-quarantined-serializable-object-unsafe!` util to read quarantined Serializable objects. See [API docs](http://taoensso.github.io/nippy/taoensso.nippy.html#var-read-quarantined-serializable-object-unsafe.21) and/or [#130] for details.
  - Add `allow-and-record-any-serializable-class-unsafe` util. See [API docs](http://taoensso.github.io/nippy/taoensso.nippy.html#var-allow-and-record-any-serializable-class-unsafe) and/or [#130] for details.


## Upgrading from `v2.14` (may be BREAKING)

Likely breaking. Please see [#130] for **detailed upgrade instructions**.

### Changes

  - **[BREAKING]** Bumped minimum Clojure version from `v1.5` to `v1.7`.
  - **[BREAKING]** [#130] `thaw` will now quarantine Serializable objects whose class is not allowed by `*thaw-serializable-allowlist*`. See [#130] for details.
  - **[BREAKING]** `:nippy/unthawable` responses now have a standardized form: `{:nippy/unthawable {:type _ :cause _ ...}`. Most folks won't care about this change unless you have code specifically to deal with `:nippy/unthawable` responses.
  - [#101] Switch default encryptor from `AES-CBC` to `AES-GCM` (faster, includes integrity check)

### New

  - [#127] Add utils: `freeze-to-string`, `thaw-from-string` (@piotr-yuxuan)
  - [#113 #114] Add support for object arrays (@isaksky)
  - [#83 #112] Add support for deftype (@isaksky)
  - [#83 #113] Add support for URIs (@isaksky)
  - [#126] `extend-freeze`: include id collision odds in docstring

### Fixes

  - [#120] Update `freezable?` to cover `nil`

---

# Earlier releases

See [here](https://github.com/taoensso/nippy/releases) for earlier releases.
