# Reproducible archives

A zip-based archive (JAR, WAR, APK, zip) that changes bytes on every build, even when its
contents didn't, defeats chunk dedup. The usual causes are per-entry timestamps and an entry
order that depends on the file system. With both fixed, plain CDC already fetches close to the
true delta. See the kotlin-stdlib results in [results.md](results.md).

## Gradle

Gradle 9.0 and later produce reproducible archives by default: fixed timestamps, a stable
entry order and fixed permissions. On older versions, set the two properties on every archive
task:

```kotlin
// build.gradle.kts
tasks.withType<AbstractArchiveTask>().configureEach {
    isPreserveFileTimestamps = false
    isReproducibleFileOrder = true
}
```

```groovy
// build.gradle
tasks.withType(AbstractArchiveTask).configureEach {
    preserveFileTimestamps = false
    reproducibleFileOrder = true
}
```

On Gradle 9, check that no build script turns these back on, for example to keep real
timestamps in a distribution zip.

## Maven

Set a fixed output timestamp. Recent versions of the archive plugins (jar, war, assembly) use
it for every entry:

```xml
<properties>
  <project.build.outputTimestamp>2026-01-01T00:00:00Z</project.build.outputTimestamp>
</properties>
```

## Checking

Build the same commit twice and compare the archives:

```sh
cargo run -p share-cli -- analyze build-1/app.jar build-2/app.jar --cdc 16k --zip 16k
```

A reproducible build needs 0% with either strategy. If `zip` needs far less than `cdc`, the
entries are stable but their metadata isn't: fix the build settings above, or publish with
`--zip` until you can.
