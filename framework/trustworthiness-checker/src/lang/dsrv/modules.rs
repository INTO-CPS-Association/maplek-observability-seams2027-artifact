//! Collecting the modules one program is made of.
//!
//! Expansion reads no files, so the collector does not either: it *asks* for
//! a module's source and the caller at the IO edge answers. That keeps the
//! whole front end testable without a filesystem, and leaves the one read in
//! the program where it already was.
//!
//! A module's path is absolute from the root, which has the empty path. A
//! `mod a::b` inside module `m` therefore declares `m::a::b`, and the file it
//! names is that path joined with `/` and suffixed `.dsrv`, relative to the
//! root file's directory.
//!
//! Modules under a package root the [`Catalogue`] registers, such as `std`,
//! are never asked for: the collector activates one itself when a `use`
//! names it, from the text compiled into the checker. An import never asks
//! for a file, so only `mod` reaches the filesystem.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use crate::lang::dsrv::ast::AstShared;
use crate::lang::dsrv::catalogue::Catalogue;
use crate::lang::dsrv::path::{ImportKind, ModuleName, PathSegment, UseTree};
use crate::lang::dsrv::source::TypeName;
use crate::lang::dsrv::source_map::{SourceArchive, SourceFile, SourceLabel};
use crate::lang::dsrv::span::Span;
use crate::lang::dsrv::syntax::{DsrvSyntaxError, ParsedDeclaration, ParsedSpecification};

/// A module's name, absolute from the root module.
pub type ModulePath = Vec<ModuleName>;

/// A path as a diagnostic should print it.
pub fn show_path(path: &[ModuleName]) -> String {
    if path.is_empty() {
        return "the root module".to_owned();
    }
    path.iter()
        .map(ModuleName::as_str)
        .collect::<Vec<_>>()
        .join("::")
}

/// The file a module path names, relative to the root file's directory.
///
/// `a::b` is `a/b.dsrv`, so a module with submodules sits beside the
/// directory holding them.
pub fn module_file(path: &[ModuleName]) -> String {
    let mut file = path
        .iter()
        .map(ModuleName::as_str)
        .collect::<Vec<_>>()
        .join("/");
    file.push_str(".dsrv");
    file
}

/// What one leaf of a `use` names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImportItems {
    /// `use m` — the module itself, so `m::X` may be written.
    Module,
    /// `use m::*` — every item of the module.
    All,
    /// `use m::T` — one type.
    Type(TypeName),
    /// `use m::T::X` — one constructor of a type.
    Constructor { ty: TypeName, tag: TypeName },
    /// `use m::T::*` — every constructor of a type.
    Constructors(TypeName),
}

/// One thing a `use` line asks for, with the module resolved to an absolute
/// path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Import {
    pub module: ModulePath,
    pub items: ImportItems,
    pub span: Span,
}

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    #[error("`{spelling}` at {span:?} names no module: a path must begin with a module")]
    NoModule { spelling: String, span: Span },

    #[error("`{spelling}` at {span:?} reaches past a constructor")]
    TooDeep { spelling: String, span: Span },

    #[error("`self` at {span:?} may only begin a path")]
    MisplacedSelf { span: Span },
}

/// Every item a `use` asks for, with `self` resolved against the module the
/// line was written in.
///
/// A group entry is a `use` relative to the enclosing path, so the tree is
/// flattened here and each leaf becomes one `Import`.
pub fn imports_of(tree: &UseTree, current: &[ModuleName]) -> Result<Vec<Import>, ImportError> {
    let mut found = Vec::new();
    flatten(tree, &[], current, &mut found)?;
    Ok(found)
}

fn flatten(
    tree: &UseTree,
    prefix: &[PathSegment],
    current: &[ModuleName],
    found: &mut Vec<Import>,
) -> Result<(), ImportError> {
    // `self` as a whole group entry names the module the prefix reaches,
    // which is how `use a::b::{self, C}` imports `b` alongside `b::C`.
    if tree.path() == [PathSegment::Zelf] && !prefix.is_empty() {
        return match tree.kind() {
            ImportKind::Item => {
                found.push(classify(prefix, false, current, tree)?);
                Ok(())
            }
            _ => Err(ImportError::MisplacedSelf { span: tree.span() }),
        };
    }
    let mut segments = prefix.to_vec();
    for (index, segment) in tree.path().iter().enumerate() {
        // Anywhere else, `self` may only begin the whole path.
        if matches!(segment, PathSegment::Zelf) && !(prefix.is_empty() && index == 0) {
            return Err(ImportError::MisplacedSelf { span: tree.span() });
        }
        segments.push(segment.clone());
    }
    match tree.kind() {
        ImportKind::Group(items) => {
            for item in items {
                flatten(item, &segments, current, found)?;
            }
            Ok(())
        }
        kind => {
            let glob = matches!(kind, ImportKind::Glob);
            found.push(classify(&segments, glob, current, tree)?);
            Ok(())
        }
    }
}

/// Split a path into the module it reaches and the names inside it.
///
/// The split is the lexical one: the leading lowercase run names the
/// module, and the capitalised segments after it name a type and its tag.
fn classify(
    segments: &[PathSegment],
    glob: bool,
    current: &[ModuleName],
    tree: &UseTree,
) -> Result<Import, ImportError> {
    let spelling = || {
        segments
            .iter()
            .map(PathSegment::as_str)
            .collect::<Vec<_>>()
            .join("::")
    };
    let mut module: ModulePath = Vec::new();
    let mut names: Vec<TypeName> = Vec::new();
    // A path through `self` names a module even in the root, whose path is
    // empty; one with no segments at all names none.
    let mut rooted = false;
    for segment in segments {
        match segment {
            PathSegment::Zelf => {
                module.extend_from_slice(current);
                rooted = true;
            }
            PathSegment::Module(name) if names.is_empty() => module.push(name.clone()),
            // A lowercase segment after a capitalised one would be an item
            // inside a type, which nothing names.
            PathSegment::Module(_) => {
                return Err(ImportError::TooDeep {
                    spelling: spelling(),
                    span: tree.span(),
                });
            }
            PathSegment::Name(name) => names.push(name.clone()),
        }
    }
    if module.is_empty() && !rooted {
        return Err(ImportError::NoModule {
            spelling: spelling(),
            span: tree.span(),
        });
    }
    let items = match (names.as_slice(), glob) {
        ([], false) => ImportItems::Module,
        ([], true) => ImportItems::All,
        ([ty], false) => ImportItems::Type(ty.clone()),
        ([ty], true) => ImportItems::Constructors(ty.clone()),
        ([ty, tag], false) => ImportItems::Constructor {
            ty: ty.clone(),
            tag: tag.clone(),
        },
        _ => {
            return Err(ImportError::TooDeep {
                spelling: spelling(),
                span: tree.span(),
            });
        }
    };
    Ok(Import {
        module,
        items,
        span: tree.span(),
    })
}

#[derive(Debug, thiserror::Error)]
pub enum ModuleCollectError {
    #[error("module {path} is declared more than once")]
    DuplicateModule { path: String },

    #[error("module {path} was declared but never supplied")]
    MissingModule { path: String },

    // `show_path` already spells the root as a phrase, so the message reads
    // around the path rather than putting "module" in front of it.
    #[error("{path} does not parse: {source}")]
    Syntax {
        path: String,
        #[source]
        source: DsrvSyntaxError,
    },

    #[error(
        "module {path} cannot be declared: the `{root}` package is built into the checker and owns every module under it"
    )]
    ReservedModule {
        path: String,
        root: &'static str,
        span: Span,
    },

    #[error(
        "no embedded module {path}, but {importer} imports it at {span:?}: the `{root}` package built into the checker does not provide it"
    )]
    UnknownEmbeddedModule {
        path: String,
        importer: String,
        root: &'static str,
        span: Span,
    },

    #[error(
        "embedded module {importer} imports {path} at {span:?}, which is not built into the checker"
    )]
    EmbeddedImportOutsideCatalogue {
        path: String,
        importer: String,
        span: Span,
    },

    #[error("embedded module {path} declares a module at {span:?}, which only an application may")]
    EmbeddedModuleDeclaration { path: String, span: Span },
}

/// Every module of one program, parsed, keyed by absolute path, with the
/// archive of their text.
pub struct ModuleSources {
    modules: BTreeMap<ModulePath, ParsedSpecification>,
    /// The modules activated from the catalogue rather than supplied.
    embedded: BTreeSet<ModulePath>,
    root_source: String,
    archive: AstShared<SourceArchive>,
}

impl ModuleSources {
    pub(crate) fn map_parsed<E>(
        mut self,
        mut map: impl FnMut(&[ModuleName], ParsedSpecification) -> Result<ParsedSpecification, E>,
    ) -> Result<Self, E> {
        self.modules = self
            .modules
            .into_iter()
            .map(|(path, parsed)| Ok((path.clone(), map(&path, parsed)?)))
            .collect::<Result<_, E>>()?;
        Ok(self)
    }

    /// Take the root module out, leaving the rest behind.
    pub(crate) fn into_root(mut self) -> ParsedSpecification {
        self.modules
            .remove(&ModulePath::new())
            .expect("the root module is always collected")
    }

    /// The root module's text, exactly as it was supplied.
    pub fn root_source(&self) -> &str {
        &self.root_source
    }

    /// The text of every module, which the expanded program owns.
    pub(crate) fn archive(&self) -> &AstShared<SourceArchive> {
        &self.archive
    }

    pub(crate) fn get(&self, path: &[ModuleName]) -> Option<&ParsedSpecification> {
        self.modules.get(path)
    }

    /// Whether the module at `path` was activated from the catalogue, and
    /// so is read under its own header alone.
    pub fn is_embedded(&self, path: &[ModuleName]) -> bool {
        self.embedded.contains(path)
    }

    /// Whether a module of this path was collected.
    pub fn contains(&self, path: &[ModuleName]) -> bool {
        self.modules.contains_key(path)
    }

    /// Every collected path, the root's empty one included, in order.
    pub fn paths(&self) -> impl Iterator<Item = &[ModuleName]> {
        self.modules.keys().map(Vec::as_slice)
    }

    pub fn len(&self) -> usize {
        self.modules.len()
    }

    pub fn is_empty(&self) -> bool {
        self.modules.is_empty()
    }
}

/// Printed by path: the parsed trees themselves are too large to be useful
/// in a failure message.
impl fmt::Debug for ModuleSources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(self.modules.keys().map(|path| show_path(path)))
            .finish()
    }
}

/// How a pending filesystem module was requested.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModuleRequestKind {
    /// Declared explicitly via `mod`.
    Declared,
    /// Discovered transitively via `use` when opt-in import resolution is enabled.
    Imported,
}

/// Drives module collection without performing any IO.
///
/// Ask it for the next module it needs, supply that module's source, repeat
/// until it asks for nothing. By default it asks only for modules a `mod`
/// declared; the catalogue's are activated without asking. When constructed
/// with import resolution enabled, non-catalogue `use` imports also request
/// modules from the caller (which may `supply` or `decline` them).
pub struct ModuleCollector {
    modules: BTreeMap<ModulePath, ParsedSpecification>,
    pending: VecDeque<(ModulePath, ModuleRequestKind)>,
    declared_mods: BTreeSet<ModulePath>,
    declined: BTreeSet<ModulePath>,
    embedded: BTreeSet<ModulePath>,
    catalogue: &'static Catalogue,
    resolve_imports: bool,
    root_source: String,
    archive: SourceArchive,
}

/// The label of a module supplied without one.
fn supplied_label(path: &[ModuleName]) -> SourceLabel {
    SourceLabel::Supplied(format!("<{}>", show_path(path)).into())
}

impl ModuleCollector {
    /// Begin from the root module's source.
    pub fn new(root: &str) -> Result<Self, ModuleCollectError> {
        Self::with_label(root, supplied_label(&[]))
    }

    /// Begin from the root module's source, which diagnostics name `label`.
    pub fn with_label(root: &str, label: SourceLabel) -> Result<Self, ModuleCollectError> {
        Self::with_catalogue(root, label, &Catalogue::STANDARD)
    }

    /// Begin from the root module's source with opt-in resolution of
    /// non-catalogue `use` imports (used when a package manifest is present).
    pub fn with_label_resolving_imports(
        root: &str,
        label: SourceLabel,
    ) -> Result<Self, ModuleCollectError> {
        Self::with_catalogue_and_imports(root, label, &Catalogue::STANDARD, true)
    }

    /// Begin from the root module's source, activating embedded modules
    /// from `catalogue`.
    pub fn with_catalogue(
        root: &str,
        label: SourceLabel,
        catalogue: &'static Catalogue,
    ) -> Result<Self, ModuleCollectError> {
        Self::with_catalogue_and_imports(root, label, catalogue, false)
    }

    fn with_catalogue_and_imports(
        root: &str,
        label: SourceLabel,
        catalogue: &'static Catalogue,
        resolve_imports: bool,
    ) -> Result<Self, ModuleCollectError> {
        let mut collector = Self {
            modules: BTreeMap::new(),
            pending: VecDeque::new(),
            declared_mods: BTreeSet::new(),
            declined: BTreeSet::new(),
            embedded: BTreeSet::new(),
            catalogue,
            resolve_imports,
            root_source: root.to_owned(),
            archive: SourceArchive::new(),
        };
        collector.add(ModulePath::new(), root, label)?;
        Ok(collector)
    }

    /// The next module whose source is needed, or `None` when complete.
    pub fn next_request(&self) -> Option<&[ModuleName]> {
        self.pending.front().map(|(path, _)| path.as_slice())
    }

    /// Whether the pending request came from `mod` or opt-in `use` resolution.
    pub fn next_request_kind(&self) -> Option<ModuleRequestKind> {
        self.pending.front().map(|(_, kind)| *kind)
    }

    /// Supply the source of the module `next_request` last named.
    pub fn supply(&mut self, source: &str) -> Result<(), ModuleCollectError> {
        let label = supplied_label(
            self.next_request()
                .expect("supply answers an outstanding request"),
        );
        self.supply_labelled(source, label)
    }

    /// Supply the source of the module `next_request` last named, which
    /// diagnostics name `label`.
    pub fn supply_labelled(
        &mut self,
        source: &str,
        label: SourceLabel,
    ) -> Result<(), ModuleCollectError> {
        let (path, _) = self
            .pending
            .pop_front()
            .expect("supply answers an outstanding request");
        self.add(path, source, label)
    }

    /// Decline the pending `Imported` request when no package supplies it,
    /// leaving expansion to report the missing module at its `use` site.
    pub fn decline(&mut self) {
        let (path, kind) = self
            .pending
            .pop_front()
            .expect("decline answers an outstanding request");
        assert_eq!(
            kind,
            ModuleRequestKind::Imported,
            "only import requests may be declined"
        );
        self.declined.insert(path);
    }

    pub fn finish(self) -> Result<ModuleSources, ModuleCollectError> {
        if let Some((path, _)) = self.pending.front() {
            return Err(ModuleCollectError::MissingModule {
                path: show_path(path),
            });
        }
        Ok(ModuleSources {
            modules: self.modules,
            embedded: self.embedded,
            root_source: self.root_source,
            archive: AstShared::new(self.archive),
        })
    }

    /// Add one module, then every embedded module it activates, and those
    /// they activate in turn.
    fn add(
        &mut self,
        path: ModulePath,
        source: &str,
        label: SourceLabel,
    ) -> Result<(), ModuleCollectError> {
        let mut activated = Vec::new();
        self.add_one(path, source, label, false, &mut activated)?;
        while let Some(path) = activated.pop() {
            let module = self
                .catalogue
                .get(&path)
                .expect("only a module the catalogue holds is activated");
            self.embedded.insert(path.clone());
            self.add_one(
                path,
                module.source,
                SourceLabel::Embedded(module.file.into()),
                true,
                &mut activated,
            )?;
        }
        Ok(())
    }

    fn add_one(
        &mut self,
        path: ModulePath,
        source: &str,
        label: SourceLabel,
        embedded: bool,
        activated: &mut Vec<ModulePath>,
    ) -> Result<(), ModuleCollectError> {
        let parsed = crate::lang::dsrv::syntax::parse_specification(source).map_err(|source| {
            ModuleCollectError::Syntax {
                path: show_path(&path),
                source,
            }
        })?;
        let parsed = parsed.with_source(self.archive.push(SourceFile::new(
            label,
            path.clone(),
            source,
        )));
        for declaration in parsed.declarations() {
            match declaration {
                ParsedDeclaration::Mod {
                    path: declared,
                    span,
                } => {
                    if embedded {
                        return Err(ModuleCollectError::EmbeddedModuleDeclaration {
                            path: show_path(&path),
                            span: *span,
                        });
                    }
                    let mut full = path.clone();
                    full.extend(declared.iter().cloned());
                    // A registered root owns its whole prefix, so nothing an
                    // application declares may sit under it.
                    if let Some(root) = self.catalogue.owner(&full) {
                        return Err(ModuleCollectError::ReservedModule {
                            path: show_path(&full),
                            root,
                            span: *span,
                        });
                    }
                    // A path names one file, so two `mod` declarations of it
                    // would read the same file twice under one name.
                    if !self.declared_mods.insert(full.clone()) {
                        return Err(ModuleCollectError::DuplicateModule {
                            path: show_path(&full),
                        });
                    }
                    self.declined.remove(&full);
                    if self.modules.contains_key(&full) {
                        continue;
                    }
                    if let Some((_, kind)) = self.pending.iter_mut().find(|(p, _)| p == &full) {
                        *kind = ModuleRequestKind::Declared;
                    } else {
                        self.pending.push_back((full, ModuleRequestKind::Declared));
                    }
                }
                ParsedDeclaration::Use { tree, .. } if !tree.is_experimental() => {
                    // A malformed import is expansion's to report, where it
                    // is reported for every module alike.
                    let Ok(imports) = imports_of(tree, &path) else {
                        continue;
                    };
                    for import in imports {
                        self.activate(&path, embedded, import, activated)?;
                    }
                }
                _ => {}
            }
        }
        self.modules.insert(path, parsed);
        Ok(())
    }

    /// Activate the embedded module `import` names, if it names one. When
    /// opt-in import resolution is enabled, non-catalogue imports are queued
    /// for the caller to supply or decline; otherwise imports never ask for
    /// a file and expansion reports any undeclared module.
    fn activate(
        &mut self,
        importer: &ModulePath,
        embedded: bool,
        import: Import,
        activated: &mut Vec<ModulePath>,
    ) -> Result<(), ModuleCollectError> {
        let Some(root) = self.catalogue.owner(&import.module) else {
            if embedded && import.module != *importer {
                return Err(ModuleCollectError::EmbeddedImportOutsideCatalogue {
                    path: show_path(&import.module),
                    importer: show_path(importer),
                    span: import.span,
                });
            }
            if self.resolve_imports
                && import.module != *importer
                && !self.modules.contains_key(&import.module)
                && !self.declined.contains(&import.module)
                && !self.pending.iter().any(|(p, _)| p == &import.module)
            {
                self.pending
                    .push_back((import.module, ModuleRequestKind::Imported));
            }
            return Ok(());
        };
        if self.catalogue.get(&import.module).is_none() {
            return Err(ModuleCollectError::UnknownEmbeddedModule {
                path: show_path(&import.module),
                importer: show_path(importer),
                root,
                span: import.span,
            });
        }
        // A module imported twice, or reached along two paths, is read once.
        if import.module != *importer
            && !self.modules.contains_key(&import.module)
            && !activated.contains(&import.module)
        {
            activated.push(import.module);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use test_log::test;

    const HEADER: &str = "use experimental::{modules}\n";

    fn name(s: &str) -> ModuleName {
        ModuleName::new(s).expect("a lowercase name")
    }

    /// Collect a program whose modules are supplied from a table rather than
    /// a filesystem, which is the whole point of the sans-IO shape.
    fn collect(root: &str, sources: &[(&str, &str)]) -> Result<ModuleSources, ModuleCollectError> {
        let mut collector = ModuleCollector::new(root)?;
        while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
            let wanted = show_path(&path);
            let source = sources
                .iter()
                .find(|(name, _)| *name == wanted)
                .unwrap_or_else(|| panic!("no source for {wanted}"))
                .1;
            collector.supply(source)?;
        }
        collector.finish()
    }

    #[test]
    fn a_program_with_no_modules_is_just_its_root() {
        let sources = collect(&format!("{HEADER}in x: Int\n"), &[]).expect("collected");
        assert_eq!(sources.len(), 1);
        assert_eq!(sources.paths().collect::<Vec<_>>(), [[].as_slice()]);
    }

    #[test]
    fn a_declared_module_is_collected() {
        let sources = collect(
            &format!("{HEADER}mod store\nin x: Int\n"),
            &[("store", &format!("{HEADER}in y: Int\n"))],
        )
        .expect("collected");
        assert_eq!(sources.len(), 2);
        assert!(sources.contains(&[name("store")]));
    }

    #[test]
    fn a_module_may_declare_its_own_submodules() {
        let sources = collect(
            &format!("{HEADER}mod a\nin x: Int\n"),
            &[
                ("a", &format!("{HEADER}mod b\nin y: Int\n")),
                ("a::b", &format!("{HEADER}in z: Int\n")),
            ],
        )
        .expect("collected");
        assert_eq!(sources.len(), 3);
        assert!(sources.contains(&[name("a"), name("b")]));
    }

    /// A submodule's path is absolute, so `mod b` inside `a` is `a::b` rather
    /// than a second root-level `b`.
    #[test]
    fn a_submodule_path_is_absolute_from_the_root() {
        let sources = collect(
            &format!("{HEADER}mod a\nin x: Int\n"),
            &[
                ("a", &format!("{HEADER}mod b\nin y: Int\n")),
                ("a::b", &format!("{HEADER}in z: Int\n")),
            ],
        )
        .expect("collected");
        assert!(!sources.contains(&[name("b")]), "b is not at the root");
    }

    #[test]
    fn a_nested_declaration_names_a_nested_path() {
        let sources = collect(
            &format!("{HEADER}mod lib::inner\nin x: Int\n"),
            &[("lib::inner", &format!("{HEADER}in y: Int\n"))],
        )
        .expect("collected");
        assert!(sources.contains(&[name("lib"), name("inner")]));
    }

    #[test]
    fn declaring_one_module_twice_is_an_error() {
        let error = collect(
            &format!("{HEADER}mod a\nmod a\nin x: Int\n"),
            &[("a", &format!("{HEADER}in y: Int\n"))],
        )
        .expect_err("a duplicate");
        assert!(
            matches!(&error, ModuleCollectError::DuplicateModule { path } if path == "a"),
            "got {error:?}",
        );
    }

    /// Two different files can name the same module: the root's `mod a::b`
    /// and `a`'s own `mod b` both mean `a::b`.
    #[test]
    fn two_files_may_not_name_the_same_module() {
        let error = collect(
            &format!("{HEADER}mod a\nmod a::b\nin x: Int\n"),
            &[
                ("a", &format!("{HEADER}mod b\nin y: Int\n")),
                ("a::b", &format!("{HEADER}in z: Int\n")),
            ],
        )
        .expect_err("a duplicate");
        assert!(
            matches!(&error, ModuleCollectError::DuplicateModule { path } if path == "a::b"),
            "got {error:?}",
        );
    }

    #[test]
    fn a_module_that_is_never_supplied_is_reported() {
        let collector =
            ModuleCollector::new(&format!("{HEADER}mod missing\nin x: Int\n")).expect("root");
        let error = collector.finish().expect_err("unsupplied");
        assert!(
            matches!(&error, ModuleCollectError::MissingModule { path } if path == "missing"),
            "got {error:?}",
        );
    }

    #[test]
    fn a_syntax_error_names_the_module_it_is_in() {
        let error = collect(
            &format!("{HEADER}mod a\nin x: Int\n"),
            &[("a", "this is not dsrv @@@")],
        )
        .expect_err("a syntax error");
        assert!(
            matches!(&error, ModuleCollectError::Syntax { path, .. } if path == "a"),
            "got {error:?}",
        );
    }

    /// The root has no name of its own, so a message about it must not read
    /// "in module the root module".
    #[test]
    fn a_syntax_error_in_the_root_reads_as_a_sentence() {
        let Err(error) = ModuleCollector::new("this is not dsrv @@@") else {
            panic!("a syntax error");
        };
        let message = error.to_string();
        assert!(
            message.starts_with("the root module does not parse:"),
            "got {message}",
        );
    }

    #[test]
    fn a_module_path_names_a_file_under_its_parents() {
        assert_eq!(module_file(&[name("store")]), "store.dsrv");
        assert_eq!(module_file(&[name("lib"), name("inner")]), "lib/inner.dsrv");
    }

    #[test]
    fn the_root_module_prints_as_itself() {
        assert_eq!(show_path(&[]), "the root module");
        assert_eq!(show_path(&[name("a"), name("b")]), "a::b");
    }
}

#[cfg(test)]
mod import_tests {
    use super::*;

    use crate::lang::dsrv::syntax::parse_specification;
    use test_log::test;

    fn name(s: &str) -> ModuleName {
        ModuleName::new(s).expect("a lowercase name")
    }

    fn ty(s: &str) -> TypeName {
        TypeName::new(s).expect("a type name")
    }

    /// Every import one `use` line asks for, read from the module `current`.
    fn imports(line: &str, current: &[ModuleName]) -> Vec<Import> {
        let source = format!("use experimental::{{modules}}\n{line}\nin x: Int\n");
        let parsed = parse_specification(&source).unwrap_or_else(|e| panic!("{source}: {e}"));
        let (_, declarations, _) = parsed.into_parts();
        declarations
            .iter()
            .filter_map(|declaration| match declaration {
                ParsedDeclaration::Use { tree, .. } if !tree.is_experimental() => Some(tree),
                _ => None,
            })
            .flat_map(|tree| imports_of(tree, current).expect("a resolvable import"))
            .collect()
    }

    fn error(line: &str) -> ImportError {
        let source = format!("use experimental::{{modules}}\n{line}\nin x: Int\n");
        let parsed = parse_specification(&source).unwrap_or_else(|e| panic!("{source}: {e}"));
        let (_, declarations, _) = parsed.into_parts();
        let tree = declarations
            .iter()
            .find_map(|declaration| match declaration {
                ParsedDeclaration::Use { tree, .. } if !tree.is_experimental() => Some(tree),
                _ => None,
            })
            .expect("a use line");
        imports_of(tree, &[]).expect_err("an import error")
    }

    #[test]
    fn a_bare_path_names_the_module_itself() {
        let found = imports("use lib::inner", &[]);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].module, vec![name("lib"), name("inner")]);
        assert_eq!(found[0].items, ImportItems::Module);
    }

    #[test]
    fn a_glob_takes_every_item() {
        let found = imports("use store::*", &[]);
        assert_eq!(found[0].module, vec![name("store")]);
        assert_eq!(found[0].items, ImportItems::All);
    }

    #[test]
    fn a_capitalised_leaf_is_a_type() {
        let found = imports("use lib::inner::Colour", &[]);
        assert_eq!(found[0].module, vec![name("lib"), name("inner")]);
        assert_eq!(found[0].items, ImportItems::Type(ty("Colour")));
    }

    #[test]
    fn two_capitalised_segments_name_a_constructor() {
        let found = imports("use lib::opt::Colour::Red", &[]);
        assert_eq!(found[0].module, vec![name("lib"), name("opt")]);
        assert_eq!(
            found[0].items,
            ImportItems::Constructor {
                ty: ty("Colour"),
                tag: ty("Red"),
            }
        );
    }

    #[test]
    fn a_glob_under_a_type_takes_its_constructors() {
        let found = imports("use lib::opt::Colour::*", &[]);
        assert_eq!(found[0].items, ImportItems::Constructors(ty("Colour")));
    }

    /// A group is flattened: each leaf becomes its own import, relative to
    /// the enclosing path.
    #[test]
    fn a_group_becomes_one_import_per_leaf() {
        let found = imports("use lib::opt::Colour::{Red, Green}", &[]);
        assert_eq!(found.len(), 2);
        assert!(
            found
                .iter()
                .all(|i| i.module == vec![name("lib"), name("opt")])
        );
        assert_eq!(
            found[1].items,
            ImportItems::Constructor {
                ty: ty("Colour"),
                tag: ty("Green"),
            }
        );
    }

    #[test]
    fn self_in_a_group_imports_the_module_alongside_its_items() {
        let found = imports("use lib::other::{self, Mode}", &[]);
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].items, ImportItems::Module);
        assert_eq!(found[1].items, ImportItems::Type(ty("Mode")));
    }

    #[test]
    fn nested_groups_flatten_to_their_leaves() {
        let found = imports("use lib::{inner::{Colour}, other::*}", &[]);
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].module, vec![name("lib"), name("inner")]);
        assert_eq!(found[0].items, ImportItems::Type(ty("Colour")));
        assert_eq!(found[1].module, vec![name("lib"), name("other")]);
        assert_eq!(found[1].items, ImportItems::All);
    }

    /// `self` is the module the line was written in, so the same text means
    /// different things in different modules.
    #[test]
    fn self_resolves_against_the_module_it_is_written_in() {
        let found = imports("use self::Colour::{Red}", &[name("store")]);
        assert_eq!(found[0].module, vec![name("store")]);
        assert_eq!(
            found[0].items,
            ImportItems::Constructor {
                ty: ty("Colour"),
                tag: ty("Red"),
            }
        );
    }

    #[test]
    fn self_in_the_root_names_the_root() {
        let found = imports("use self::Colour", &[]);
        assert!(found[0].module.is_empty(), "the root has the empty path");
    }

    #[test]
    fn a_path_reaching_past_a_constructor_is_refused() {
        assert!(matches!(
            error("use lib::opt::Colour::Red::Deeper"),
            ImportError::TooDeep { .. }
        ));
    }

    #[test]
    fn a_lowercase_segment_after_a_type_is_refused() {
        assert!(matches!(
            error("use lib::Colour::inner"),
            ImportError::TooDeep { .. }
        ));
    }

    #[test]
    fn a_type_with_no_module_is_refused() {
        assert!(matches!(error("use Colour"), ImportError::NoModule { .. }));
    }

    #[test]
    fn opt_in_import_resolution_requests_transitive_imports_and_supports_decline() {
        const MOD_HEADER: &str = "use experimental::{modules}\n";
        let root = format!("{MOD_HEADER}use domain::*\nuse missing::*\nin x: Int\n");
        let domain = format!("{MOD_HEADER}use dep::*\nuse missing::*\n");
        let dep = format!("{MOD_HEADER}use std::option::Option\n");
        let mut collector = ModuleCollector::with_label_resolving_imports(
            &root,
            SourceLabel::Path("root.dsrv".into()),
        )
        .expect("root parses");

        let mut declined_missing = 0;
        while let Some(path) = collector.next_request().map(<[ModuleName]>::to_vec) {
            assert_eq!(
                collector.next_request_kind(),
                Some(ModuleRequestKind::Imported)
            );
            match show_path(&path).as_str() {
                "domain" => collector.supply(&domain).expect("domain"),
                "dep" => collector.supply(&dep).expect("dep"),
                "missing" => {
                    declined_missing += 1;
                    collector.decline();
                }
                other => panic!("unexpected request: {other}"),
            }
        }
        let sources = collector.finish().expect("collected");
        assert_eq!(declined_missing, 1, "declined import is not re-requested");
        assert!(sources.contains(&[name("domain")]));
        assert!(sources.contains(&[name("dep")]));
        assert!(sources.is_embedded(&[name("std"), name("option")]));
        assert!(!sources.contains(&[name("missing")]));
    }

    #[test]
    fn duplicate_mod_remains_an_error_when_import_resolution_is_enabled() {
        let err = ModuleCollector::with_label_resolving_imports(
            "use experimental::{modules}\nmod a\nmod a\nin x: Int\n",
            SourceLabel::Path("root.dsrv".into()),
        )
        .err()
        .expect("duplicate mod rejected");
        assert!(matches!(err, ModuleCollectError::DuplicateModule { .. }));
    }
}
