//! Importing a file as a version.
//!
//! Planned (Section 2): `import(store, path, strategy, name)` chunks the file, adds each chunk
//! as a blob (protected by temp tags during the import), adds the manifest meta blob and the
//! root `HashSeq`, then sets a persistent named tag.
