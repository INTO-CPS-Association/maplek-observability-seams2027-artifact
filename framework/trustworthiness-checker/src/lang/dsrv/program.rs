//! Shared filesystem boundary for loading and expanding complete DSRV programs.
//!
//! By default only explicit `mod` declarations read from the filesystem (and
//! embedded `std`/`rpio` modules activate from the built-in catalogue). When an
//! adjacent opt-in `dsrv.toml` package manifest sits beside the root `.dsrv`
//! file, non-catalogue `use` imports also resolve transitively through its
//! ordered `search` paths (relative to `dsrv.toml`), preserving existing `mod`
//! rules.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::Deserialize;

use super::{
    ast::DsrvSpecification,
    expand,
    expand::language::Dialect,
    modules::{
        ModuleCollector, ModulePath, ModuleRequestKind, ModuleSources, module_file, show_path,
    },
    path::ModuleName,
    source_map::SourceLabel,
};

/// Opt-in package manifest filename looked up beside the root `.dsrv` file.
pub const PACKAGE_MANIFEST_FILE: &str = "dsrv.toml";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModuleOrigin {
    Filesystem(String),
    Embedded,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivatedModule {
    pub path: String,
    pub origin: ModuleOrigin,
}

/// A program read from disk and expanded under the standard catalogue policy.
pub struct LoadedProgram {
    pub specification: DsrvSpecification,
    pub root_source: String,
    pub modules: Vec<ActivatedModule>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPackageManifest {
    /// Ordered directories searched for `<module/path>.dsrv`, relative to `dsrv.toml`.
    #[serde(default)]
    search: Vec<String>,
}

#[derive(Debug)]
struct PackageManifest {
    search: Vec<PathBuf>,
}

impl PackageManifest {
    fn from_toml(directory: &Path, text: &str, manifest_path: &Path) -> anyhow::Result<Self> {
        let raw: RawPackageManifest = toml::from_str(text)
            .with_context(|| format!("parsing package manifest {}", manifest_path.display()))?;
        let search = raw
            .search
            .into_iter()
            .map(|dir| directory.join(dir))
            .collect();
        Ok(Self { search })
    }

    /// Resolve a non-catalogue `use` import against `search` in order.
    fn resolve(&self, path: &[ModuleName]) -> Option<PathBuf> {
        let rel = module_file(path);
        self.search
            .iter()
            .map(|dir| dir.join(&rel))
            .find(|candidate| candidate.is_file())
    }
}

async fn load_adjacent_manifest(directory: &Path) -> anyhow::Result<Option<PackageManifest>> {
    let manifest_path = directory.join(PACKAGE_MANIFEST_FILE);
    match smol::fs::read_to_string(&manifest_path).await {
        Ok(text) => Ok(Some(PackageManifest::from_toml(
            directory,
            &text,
            &manifest_path,
        )?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error)
            .with_context(|| format!("reading package manifest {}", manifest_path.display())),
    }
}

async fn collect_modules_with_locations(
    file: &str,
) -> anyhow::Result<(ModuleSources, BTreeMap<ModulePath, PathBuf>)> {
    let directory = Path::new(file)
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_owned();
    let root = smol::fs::read_to_string(file)
        .await
        .with_context(|| format!("reading {file}"))?;
    let manifest = load_adjacent_manifest(&directory).await?;
    let mut collector = if manifest.is_some() {
        ModuleCollector::with_label_resolving_imports(&root, SourceLabel::Path(file.into()))?
    } else {
        ModuleCollector::with_label(&root, SourceLabel::Path(file.into()))?
    };
    let mut locations = BTreeMap::new();
    while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
        let kind = collector
            .next_request_kind()
            .expect("pending request has a kind");
        let location = match kind {
            ModuleRequestKind::Declared => directory.join(module_file(&path)),
            ModuleRequestKind::Imported => match manifest
                .as_ref()
                .expect("import requests require a package manifest")
                .resolve(&path)
            {
                Some(found) => found,
                None => {
                    collector.decline();
                    continue;
                }
            },
        };
        let source = smol::fs::read_to_string(&location).await.with_context(|| {
            format!(
                "reading module {} from {}",
                show_path(&path),
                location.display()
            )
        })?;
        locations.insert(path, location.clone());
        collector.supply_labelled(
            &source,
            SourceLabel::Path(location.display().to_string().into()),
        )?;
    }
    Ok((collector.finish()?, locations))
}

/// Read a program and every filesystem module it declares (plus transitive
/// imports resolved via an adjacent `dsrv.toml` manifest, if present).
pub async fn collect_modules_from_file(file: &str) -> anyhow::Result<ModuleSources> {
    Ok(collect_modules_with_locations(file).await?.0)
}

/// Load and expand the complete global root program without checking it.
pub async fn load_program_file(
    file: &str,
    requested_dialect: Option<Dialect>,
) -> anyhow::Result<LoadedProgram> {
    let (sources, locations) = collect_modules_with_locations(file).await?;
    let directory = Path::new(file).parent().unwrap_or_else(|| Path::new("."));
    let modules = sources
        .paths()
        .filter(|path| !path.is_empty())
        .map(|path| ActivatedModule {
            path: show_path(path),
            origin: if sources.is_embedded(path) {
                ModuleOrigin::Embedded
            } else {
                let resolved = locations
                    .get(path)
                    .cloned()
                    .unwrap_or_else(|| directory.join(module_file(path)));
                ModuleOrigin::Filesystem(resolved.display().to_string())
            },
        })
        .collect();
    let root_source = sources.root_source().to_owned();
    Ok(LoadedProgram {
        specification: expand::expand_program(sources, requested_dialect)?,
        root_source,
        modules,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TempTree {
        dir: PathBuf,
    }

    impl TempTree {
        fn new(name: &str, files: &[(&str, &str)]) -> Self {
            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let dir = std::env::temp_dir().join(format!(
                "tc-pkg-manifest-{name}-{}-{unique}",
                std::process::id()
            ));
            for (rel, contents) in files {
                let path = dir.join(rel);
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).unwrap();
                }
                std::fs::write(path, contents).unwrap();
            }
            Self { dir }
        }

        fn file(&self, rel: &str) -> String {
            self.dir.join(rel).display().to_string()
        }
    }

    impl Drop for TempTree {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[test]
    fn manifest_resolves_transitive_imports_in_search_order_without_mod_lines() {
        let tree = TempTree::new(
            "search-order",
            &[
                (
                    "app/dsrv.toml",
                    "search = [\".\", \"../maintained\", \"../frozen\"]\n",
                ),
                (
                    "app/root.dsrv",
                    "use experimental::{modules, functions, generics}\n\
                     use domain::{self}\n\
                     use std::option::Option\n\
                     in x: Int\n\
                     in o: Option<Int>\n\
                     out y: Int = domain::compute(x)\n",
                ),
                (
                    "app/domain.dsrv",
                    "use experimental::{modules, functions}\n\
                     use events::{self}\n\
                     def compute(v: Int) -> Int = events::bump(v)\n",
                ),
                (
                    "maintained/events.dsrv",
                    "use experimental::{modules, functions}\n\
                     use base::{self}\n\
                     def bump(v: Int) -> Int = base::inc(v) + 10\n",
                ),
                (
                    "frozen/events.dsrv",
                    "this frozen copy must be shadowed by ../maintained\n",
                ),
                (
                    "frozen/base.dsrv",
                    "use experimental::{modules, functions}\n\
                     def inc(v: Int) -> Int = v + 1\n",
                ),
                (
                    "app/std/option.dsrv",
                    "built-in std::option must never be shadowed by search paths\n",
                ),
            ],
        );

        let loaded = smol::block_on(load_program_file(&tree.file("app/root.dsrv"), None))
            .expect("manifest-backed program loads cleanly");
        let paths: Vec<&str> = loaded.modules.iter().map(|m| m.path.as_str()).collect();
        assert!(paths.contains(&"domain"), "{paths:?}");
        assert!(paths.contains(&"events"), "{paths:?}");
        assert!(paths.contains(&"base"), "{paths:?}");
        assert!(paths.contains(&"std::option"), "{paths:?}");
        let events_origin = loaded.modules.iter().find(|m| m.path == "events").unwrap();
        assert!(
            matches!(&events_origin.origin, ModuleOrigin::Filesystem(p) if p.ends_with("maintained/events.dsrv")),
            "{events_origin:?}"
        );
        let std_origin = loaded
            .modules
            .iter()
            .find(|m| m.path == "std::option")
            .unwrap();
        assert_eq!(std_origin.origin, ModuleOrigin::Embedded);
    }

    #[test]
    fn manifest_preserves_explicit_mod_and_reports_undeclared_imports() {
        let tree = TempTree::new(
            "mixed-and-missing",
            &[
                ("dsrv.toml", "search = [\".\"]\n"),
                (
                    "mixed.dsrv",
                    "use experimental::{modules, functions}\n\
                     mod local_a\n\
                     use local_a::{self}\n\
                     in x: Int\n\
                     out y: Int = local_a::id(x)\n",
                ),
                (
                    "local_a.dsrv",
                    "use experimental::{modules, functions}\n\
                     use local_b::{self}\n\
                     def id(v: Int) -> Int = local_b::id(v)\n",
                ),
                (
                    "local_b.dsrv",
                    "use experimental::{modules, functions}\n\
                     def id(v: Int) -> Int = v\n",
                ),
                (
                    "missing.dsrv",
                    "use experimental::{modules}\n\
                     use nonexistent::*\n\
                     in x: Int\n",
                ),
            ],
        );

        let mixed = smol::block_on(load_program_file(&tree.file("mixed.dsrv"), None))
            .expect("explicit mod + transitive use works");
        assert!(mixed.modules.iter().any(|m| m.path == "local_a"));
        assert!(mixed.modules.iter().any(|m| m.path == "local_b"));

        let err = smol::block_on(load_program_file(&tree.file("missing.dsrv"), None))
            .err()
            .expect("missing import must fail");
        let msg = format!("{err:#}");
        assert!(msg.contains("no module nonexistent is declared"), "{msg}");
    }

    #[test]
    fn manifest_rejects_unknown_fields() {
        let bad_field = TempTree::new(
            "unknown-field",
            &[
                ("dsrv.toml", "unknown_key = true\n"),
                ("root.dsrv", "in x: Int\n"),
            ],
        );
        let err = smol::block_on(load_program_file(&bad_field.file("root.dsrv"), None))
            .err()
            .expect("unknown manifest field must fail");
        assert!(
            format!("{err:#}").contains("parsing package manifest"),
            "{err:#}"
        );
    }

    #[test]
    fn manifest_detects_cyclic_transitive_imports() {
        let tree = TempTree::new(
            "cycle",
            &[
                ("dsrv.toml", "search = [\".\"]\n"),
                (
                    "root.dsrv",
                    "use experimental::{modules, functions}\n\
                     use a::{self}\n\
                     in x: Int\n\
                     out y: Int = a::f(x)\n",
                ),
                (
                    "a.dsrv",
                    "use experimental::{modules, functions}\n\
                     use b::{self}\n\
                     def f(v: Int) -> Int = b::g(v)\n",
                ),
                (
                    "b.dsrv",
                    "use experimental::{modules, functions}\n\
                     use a::{self}\n\
                     def g(v: Int) -> Int = a::f(v)\n",
                ),
            ],
        );
        let err = smol::block_on(load_program_file(&tree.file("root.dsrv"), None))
            .err()
            .expect("cyclic imports must error");
        assert!(
            format!("{err:#}").contains("cycle") || format!("{err:#}").contains("->"),
            "{err:#}"
        );
    }
}
