use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};

use devsync::protocol::{Plan, PlanKind};
use devsync::snapshot::{Entry, Snapshot, delta_state_id, state_id, validate_relative_path};
use devsync::transport::RemoteState;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlanMode {
    Full,
    Delta,
}

pub struct Planner<'a> {
    root: &'a Path,
    acknowledged: &'a Snapshot,
}

impl<'a> Planner<'a> {
    pub fn new(root: &'a Path, acknowledged: &'a Snapshot) -> Self {
        Self { root, acknowledged }
    }

    pub fn plan(
        &self,
        requested: PlanMode,
        changed: &BTreeSet<PathBuf>,
        remote: &RemoteState,
    ) -> Result<Plan> {
        let local_state_id = &self.acknowledged.state_id;
        let same_state = !remote.recovery_required
            && remote.generation == self.acknowledged.generation
            && remote.state_id == *local_state_id;
        let mode = if same_state
            && requested == PlanMode::Delta
            && !dirty_is_ambiguous(changed, &self.acknowledged.entries)
        {
            PlanMode::Delta
        } else {
            PlanMode::Full
        };
        let kind = match mode {
            PlanMode::Full => PlanKind::Full {
                entries: full_entries(self.root)?,
            },
            PlanMode::Delta => PlanKind::Delta {
                changes: dirty_entries(self.root, changed, &self.acknowledged.entries)?,
            },
        };
        if matches!(&kind, PlanKind::Delta { changes } if changes.is_empty()) {
            return Ok(Plan {
                expected_generation: remote.generation,
                expected_state_id: remote.state_id.clone(),
                generation: remote.generation,
                state_id: remote.state_id.clone(),
                kind,
            });
        }
        let generation = remote
            .generation
            .checked_add(1)
            .context("remote generation overflow")?;
        let desired_state_id = match &kind {
            PlanKind::Full { entries } => state_id(entries)?,
            PlanKind::Delta { changes } => delta_state_id(local_state_id, generation, changes)?,
        };
        if !remote.recovery_required && !same_state && desired_state_id == remote.state_id {
            // The remote already committed this exact tree. Adopt its generation
            // without sending another protocol transaction.
            return Ok(Plan {
                expected_generation: remote.generation,
                expected_state_id: remote.state_id.clone(),
                generation: remote.generation,
                state_id: remote.state_id.clone(),
                kind,
            });
        }
        Ok(Plan {
            expected_generation: remote.generation,
            expected_state_id: remote.state_id.clone(),
            generation,
            state_id: desired_state_id,
            kind,
        })
    }
}

pub fn commit_snapshot(snapshot: &mut Snapshot, plan: &Plan) {
    match &plan.kind {
        PlanKind::Full { entries } => snapshot.entries.clone_from(entries),
        PlanKind::Delta { changes } => {
            for (path, entry) in changes {
                match entry {
                    Some(entry) => {
                        snapshot.entries.insert(path.clone(), entry.clone());
                    }
                    None => {
                        snapshot.entries.remove(path);
                    }
                }
            }
        }
    }
    snapshot.generation = plan.generation;
    snapshot.state_id.clone_from(&plan.state_id);
}

pub fn full_entries(root: &Path) -> Result<BTreeMap<PathBuf, Entry>> {
    let paths = manifest(root)?;
    scan_entries(root, paths)
}

pub fn dirty_entries(
    root: &Path,
    changed: &BTreeSet<PathBuf>,
    previous: &BTreeMap<PathBuf, Entry>,
) -> Result<BTreeMap<PathBuf, Option<Entry>>> {
    let candidates = changed
        .iter()
        .filter(|path| is_literal_candidate(path))
        .cloned()
        .collect::<BTreeSet<_>>();
    let eligible = eligible_literals(root, &candidates)?;
    let mut changes = BTreeMap::new();
    for path in candidates {
        if eligible.contains(&path) {
            let entry = Entry::from_path(&root.join(&path))
                .with_context(|| format!("scan dirty path {}", path.display()))?;
            if !previous
                .get(&path)
                .is_some_and(|previous| previous.content_matches(&entry))
            {
                changes.insert(path, Some(entry));
            }
        } else if previous.contains_key(&path) {
            changes.insert(path, None);
        }
    }
    Ok(changes)
}

pub fn needs_reconcile(root: &Path, paths: &BTreeSet<PathBuf>) -> bool {
    paths.iter().any(|path| {
        is_eligibility_path(path) || (root.join(path).is_dir() && !root.join(path).is_symlink())
    })
}

/// Drop Watchman noise that cannot change the managed tree: `.git` internals
/// (except the index signal and ignore rules) and Git-ignored paths.
pub fn retain_relevant_changes(
    root: &Path,
    mut paths: BTreeSet<PathBuf>,
) -> Result<BTreeSet<PathBuf>> {
    paths.retain(|path| {
        is_index_path(path) || is_eligibility_path(path) || is_literal_candidate(path)
    });
    let check = paths
        .iter()
        .filter(|path| !is_index_path(path))
        .cloned()
        .collect::<BTreeSet<_>>();
    for ignored in git_ignored_paths(root, &check)? {
        paths.remove(&ignored);
    }
    Ok(paths)
}

/// Consume a `.git/index` event. Returns whether the managed path set changed.
pub fn take_index_eligibility_change(
    root: &Path,
    previous: &BTreeMap<PathBuf, Entry>,
    paths: &mut BTreeSet<PathBuf>,
) -> Result<bool> {
    if !paths.remove(Path::new(".git/index")) {
        return Ok(false);
    }
    let current = manifest(root)?;
    Ok(current.len() != previous.len() || current.iter().any(|path| !previous.contains_key(path)))
}

fn is_index_path(path: &Path) -> bool {
    path == Path::new(".git/index")
}

fn is_eligibility_path(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|name| name == ".gitignore" || name == ".devsyncignore")
        || path == Path::new(".git/info/exclude")
}

fn dirty_is_ambiguous(paths: &BTreeSet<PathBuf>, previous: &BTreeMap<PathBuf, Entry>) -> bool {
    paths.iter().any(|path| {
        if path.is_dir() && !path.is_symlink() {
            return true;
        }
        previous
            .range(path.clone()..)
            .map(|(managed, _)| managed)
            .find(|managed| *managed != path)
            .is_some_and(|managed| managed.starts_with(path))
    })
}

fn scan_entries(root: &Path, paths: BTreeSet<PathBuf>) -> Result<BTreeMap<PathBuf, Entry>> {
    paths
        .into_iter()
        .map(|path| {
            let entry = Entry::from_path(&root.join(&path))
                .with_context(|| format!("scan {}", path.display()))?;
            Ok((path, entry))
        })
        .collect()
}

/// Every file to sync, including files in submodules and other nested repositories.
fn manifest(root: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut files = BTreeSet::new();
    for path in repository_manifest(root)? {
        let absolute = root.join(&path);
        if !absolute.is_dir() || absolute.is_symlink() {
            files.insert(path);
        } else if is_repository(&absolute) {
            files.extend(manifest(&absolute)?.iter().map(|file| path.join(file)));
        }
        // Any other directory is a submodule that is not checked out, so it has no files.
    }
    Ok(files)
}

fn is_repository(directory: &Path) -> bool {
    // A submodule has a `.git` file and an ordinary clone has a `.git` directory.
    directory.join(".git").exists()
}

/// Paths of one repository, and paths in the repositories directly nested in it.
#[derive(Default)]
struct PathsByRepository {
    own: BTreeSet<PathBuf>,
    /// Keyed by the nested repository; its paths are relative to it.
    nested: BTreeMap<PathBuf, BTreeSet<PathBuf>>,
}

impl PathsByRepository {
    /// Git answers questions about a path only in the repository that contains it.
    fn new(root: &Path, paths: &BTreeSet<PathBuf>) -> Self {
        let mut groups = Self::default();
        // Changes often share a directory, so look each one up on disk only once.
        let mut repositories = BTreeMap::<&Path, Option<&Path>>::new();
        for path in paths {
            let parent = path.parent().unwrap_or(Path::new(""));
            let repository = *repositories.entry(parent).or_insert_with(|| {
                parent
                    .ancestors()
                    .filter(|directory| {
                        !directory.as_os_str().is_empty() && is_repository(&root.join(directory))
                    })
                    .last()
            });
            match repository {
                Some(repository) => {
                    let relative = path
                        .strip_prefix(repository)
                        .expect("an ancestor is a prefix of its path");
                    groups
                        .nested
                        .entry(repository.to_path_buf())
                        .or_default()
                        .insert(relative.to_path_buf());
                }
                None => {
                    groups.own.insert(path.clone());
                }
            }
        }
        groups
    }

    /// The outer repository decides whether a nested repository is synced at all.
    fn outer_queries(&self) -> BTreeSet<PathBuf> {
        self.own.iter().chain(self.nested.keys()).cloned().collect()
    }
}

/// Paths Git lists for one repository. A nested repository is listed as a single directory.
fn repository_manifest(root: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut command = Command::new("git");
    command.current_dir(root).args([
        "ls-files",
        "-z",
        "--cached",
        "--others",
        "--exclude-standard",
    ]);
    if root.join(".devsyncignore").is_file() {
        command.arg("--exclude-from=.devsyncignore");
    }
    let output = command.output().context("build Git file manifest")?;
    let custom_ignored = custom_ignored_tracked(root, None)?;
    git_paths(root, output, &custom_ignored)
}

fn eligible_literals(root: &Path, candidates: &BTreeSet<PathBuf>) -> Result<BTreeSet<PathBuf>> {
    let groups = PathsByRepository::new(root, candidates);
    let mut eligible = repository_eligible_literals(root, &groups.outer_queries())?;
    for (repository, paths) in &groups.nested {
        if eligible.remove(repository) {
            let files = eligible_literals(&root.join(repository), paths)?;
            eligible.extend(files.iter().map(|file| repository.join(file)));
        }
    }
    Ok(eligible)
}

fn repository_eligible_literals(
    root: &Path,
    candidates: &BTreeSet<PathBuf>,
) -> Result<BTreeSet<PathBuf>> {
    if candidates.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut command = Command::new("git");
    command.current_dir(root).args([
        "--literal-pathspecs",
        "ls-files",
        "-z",
        "--cached",
        "--others",
        "--exclude-standard",
    ]);
    if root.join(".devsyncignore").is_file() {
        command.arg("--exclude-from=.devsyncignore");
    }
    command.arg("--").args(candidates);
    let output = command.output().context("query dirty Git paths")?;
    let custom_ignored = custom_ignored_tracked(root, Some(candidates))?;
    git_paths(root, output, &custom_ignored)
}

fn git_paths(
    root: &Path,
    output: std::process::Output,
    custom_ignored: &BTreeSet<PathBuf>,
) -> Result<BTreeSet<PathBuf>> {
    if !output.status.success() {
        bail!(
            "git ls-files failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
    }
    let mut paths = BTreeSet::new();
    for raw in output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|raw| !raw.is_empty())
    {
        let path =
            PathBuf::from(std::str::from_utf8(raw).context("Git returned a non-UTF-8 path")?);
        validate_relative_path(&path)?;
        if !custom_ignored.contains(&path)
            && path != Path::new(".devsync.toml")
            && !path.starts_with(".git")
            && fs::symlink_metadata(root.join(&path)).is_ok()
        {
            paths.insert(path);
        }
    }
    Ok(paths)
}

fn custom_ignored_tracked(
    root: &Path,
    candidates: Option<&BTreeSet<PathBuf>>,
) -> Result<BTreeSet<PathBuf>> {
    if !root.join(".devsyncignore").is_file() {
        return Ok(BTreeSet::new());
    }
    let mut command = Command::new("git");
    command.current_dir(root).args([
        "--literal-pathspecs",
        "ls-files",
        "-z",
        "--cached",
        "--ignored",
        "--exclude-from=.devsyncignore",
    ]);
    if let Some(candidates) = candidates {
        command.arg("--").args(candidates);
    }
    let output = command
        .output()
        .context("apply .devsyncignore to tracked files")?;
    if !output.status.success() {
        bail!(
            "git custom-ignore query failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
    }
    output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|raw| !raw.is_empty())
        .map(|raw| {
            Ok(PathBuf::from(
                std::str::from_utf8(raw).context("Git returned a non-UTF-8 path")?,
            ))
        })
        .collect()
}

fn git_ignored_paths(root: &Path, paths: &BTreeSet<PathBuf>) -> Result<BTreeSet<PathBuf>> {
    let groups = PathsByRepository::new(root, paths);
    let mut ignored = repository_ignored_paths(root, &groups.outer_queries())?;
    // Its rules apply even if Git ignores the file itself, as many global ignore lists do.
    ignored.remove(Path::new(".devsyncignore"));
    for (repository, paths) in &groups.nested {
        let nested = if ignored.contains(repository) {
            paths.clone()
        } else {
            let (candidates, mut dropped): (BTreeSet<_>, BTreeSet<_>) = paths
                .iter()
                .cloned()
                .partition(|path| is_literal_candidate(path));
            dropped.extend(git_ignored_paths(&root.join(repository), &candidates)?);
            dropped
        };
        ignored.extend(nested.iter().map(|path| repository.join(path)));
    }
    Ok(ignored)
}

fn repository_ignored_paths(root: &Path, paths: &BTreeSet<PathBuf>) -> Result<BTreeSet<PathBuf>> {
    if paths.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut child = Command::new("git")
        .current_dir(root)
        .args(["check-ignore", "-z", "--stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("run git check-ignore")?;
    let mut stdin = child.stdin.take().context("git check-ignore stdin")?;
    let mut payload = Vec::new();
    for path in paths {
        let Some(text) = path.to_str() else {
            continue;
        };
        payload.extend_from_slice(text.as_bytes());
        payload.push(0);
    }
    let writer = std::thread::spawn(move || stdin.write_all(&payload));
    let output = child
        .wait_with_output()
        .context("wait for git check-ignore")?;
    match writer.join() {
        Ok(Ok(())) => {}
        Ok(Err(error)) if error.kind() == ErrorKind::BrokenPipe => {}
        Ok(Err(error)) => {
            return Err(error).context("write git check-ignore stdin");
        }
        Err(_) => bail!("git check-ignore stdin writer panicked"),
    }
    if !output.status.success() {
        if output.status.code() == Some(1) {
            return Ok(BTreeSet::new());
        }
        bail!(
            "git check-ignore failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|raw| !raw.is_empty())
        .map(|raw| {
            Ok(PathBuf::from(
                std::str::from_utf8(raw).context("Git returned a non-UTF-8 path")?,
            ))
        })
        .collect()
}

fn is_literal_candidate(path: &Path) -> bool {
    validate_relative_path(path).is_ok()
        && path != Path::new(".devsync.toml")
        && !path.starts_with(".git")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn repo() -> tempfile::TempDir {
        let temp = tempfile::tempdir().unwrap();
        Command::new("git")
            .current_dir(temp.path())
            .args(["init", "-q"])
            .status()
            .unwrap();
        temp
    }

    #[test]
    fn dirty_plan_hashes_only_literal_changed_paths_and_deletes_managed_ineligible() {
        let temp = repo();
        fs::write(temp.path().join("changed"), b"new").unwrap();
        fs::write(temp.path().join("untouched"), b"old").unwrap();
        fs::write(temp.path().join("ignored"), b"old").unwrap();
        fs::write(temp.path().join(".devsyncignore"), b"ignored\n").unwrap();
        let previous = BTreeMap::from([
            (
                PathBuf::from("ignored"),
                Entry::from_path(&temp.path().join("ignored")).unwrap(),
            ),
            (
                PathBuf::from("untouched"),
                Entry::from_path(&temp.path().join("untouched")).unwrap(),
            ),
        ]);
        fs::remove_file(temp.path().join("untouched")).unwrap();
        let changed = BTreeSet::from([
            PathBuf::from("changed"),
            PathBuf::from("ignored"),
            PathBuf::from("untouched"),
        ]);
        let delta = dirty_entries(temp.path(), &changed, &previous).unwrap();
        assert!(delta[Path::new("changed")].is_some());
        assert_eq!(delta[Path::new("ignored")], None);
        assert_eq!(delta[Path::new("untouched")], None);
    }

    #[test]
    fn unchanged_dirty_path_is_a_noop() {
        let temp = repo();
        fs::write(temp.path().join("file"), b"same").unwrap();
        let previous = BTreeMap::from([(
            PathBuf::from("file"),
            Entry::from_path(&temp.path().join("file")).unwrap(),
        )]);
        let changed = BTreeSet::from([PathBuf::from("file")]);

        assert!(
            dirty_entries(temp.path(), &changed, &previous)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn remote_mismatch_forces_full_plan() {
        let temp = repo();
        fs::write(temp.path().join("file"), b"one").unwrap();
        let acknowledged = Snapshot::default();
        let plan = Planner::new(temp.path(), &acknowledged)
            .plan(
                PlanMode::Delta,
                &BTreeSet::from([PathBuf::from("file")]),
                &RemoteState {
                    generation: 7,
                    state_id: "other".into(),
                    recovery_required: false,
                },
            )
            .unwrap();
        assert!(matches!(plan.kind, PlanKind::Full { .. }));
        assert_eq!(plan.expected_generation, 7);
    }

    #[test]
    fn recovery_required_forces_a_full_transaction() {
        let temp = repo();
        let acknowledged = Snapshot::default();
        let plan = Planner::new(temp.path(), &acknowledged)
            .plan(
                PlanMode::Delta,
                &BTreeSet::new(),
                &RemoteState {
                    generation: acknowledged.generation,
                    state_id: acknowledged.state_id.clone(),
                    recovery_required: true,
                },
            )
            .unwrap();

        assert!(matches!(plan.kind, PlanKind::Full { .. }));
        assert_eq!(plan.generation, 1);
    }

    #[test]
    fn detects_ambiguous_and_eligibility_events() {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir(temp.path().join("directory")).unwrap();
        assert!(needs_reconcile(
            temp.path(),
            &BTreeSet::from([PathBuf::from("directory")])
        ));
        assert!(needs_reconcile(
            temp.path(),
            &BTreeSet::from([PathBuf::from("nested/.gitignore")])
        ));
        assert!(!needs_reconcile(
            temp.path(),
            &BTreeSet::from([PathBuf::from(".git/index")])
        ));
    }

    #[test]
    fn retain_relevant_changes_drops_ignored_and_git_noise() {
        let temp = repo();
        fs::write(temp.path().join(".gitignore"), b"snapshots/\n").unwrap();
        fs::create_dir_all(temp.path().join("snapshots/run")).unwrap();
        fs::write(temp.path().join("snapshots/run/full.txt"), b"x").unwrap();
        fs::write(temp.path().join("kept.txt"), b"y").unwrap();
        let kept = retain_relevant_changes(
            temp.path(),
            BTreeSet::from([
                PathBuf::from("snapshots/run"),
                PathBuf::from("snapshots/run/full.txt"),
                PathBuf::from(".git/index"),
                PathBuf::from(".git"),
                PathBuf::from("kept.txt"),
                PathBuf::from(".gitignore"),
                PathBuf::from(".devsync.toml"),
            ]),
        )
        .unwrap();
        assert_eq!(
            kept,
            BTreeSet::from([
                PathBuf::from(".git/index"),
                PathBuf::from("kept.txt"),
                PathBuf::from(".gitignore"),
            ])
        );
    }

    #[test]
    fn ignored_nested_gitignore_is_dropped() {
        let temp = repo();
        fs::write(temp.path().join(".gitignore"), b"vendor/\n").unwrap();
        fs::create_dir_all(temp.path().join("vendor/pkg")).unwrap();
        fs::write(temp.path().join("vendor/pkg/.gitignore"), b"*\n").unwrap();
        fs::write(temp.path().join("kept.txt"), b"y").unwrap();
        let kept = retain_relevant_changes(
            temp.path(),
            BTreeSet::from([
                PathBuf::from("vendor/pkg"),
                PathBuf::from("vendor/pkg/.gitignore"),
                PathBuf::from("kept.txt"),
                PathBuf::from(".gitignore"),
            ]),
        )
        .unwrap();
        assert_eq!(
            kept,
            BTreeSet::from([PathBuf::from("kept.txt"), PathBuf::from(".gitignore")])
        );
    }

    #[test]
    fn check_ignore_handles_large_ignored_batches() {
        let temp = repo();
        fs::write(temp.path().join(".gitignore"), b"snapshots/\n").unwrap();
        let paths = (0..12_000)
            .map(|index| PathBuf::from(format!("snapshots/{index}")))
            .collect();
        assert!(
            retain_relevant_changes(temp.path(), paths)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn index_only_force_add_and_rm_cached_change_eligibility() {
        let temp = repo();
        fs::write(temp.path().join(".gitignore"), b"ignored.txt\n").unwrap();
        fs::write(temp.path().join("ignored.txt"), b"secret").unwrap();
        fs::write(temp.path().join("kept.txt"), b"ok").unwrap();
        let previous = full_entries(temp.path()).unwrap();
        assert!(!previous.contains_key(Path::new("ignored.txt")));

        git(temp.path(), ["add", "-f", "ignored.txt"]);
        let mut paths = BTreeSet::from([PathBuf::from(".git/index")]);
        assert!(take_index_eligibility_change(temp.path(), &previous, &mut paths).unwrap());
        assert!(paths.is_empty());

        let tracked = full_entries(temp.path()).unwrap();
        assert!(tracked.contains_key(Path::new("ignored.txt")));
        git(temp.path(), ["rm", "--cached", "-q", "ignored.txt"]);
        let mut paths = BTreeSet::from([PathBuf::from(".git/index")]);
        assert!(take_index_eligibility_change(temp.path(), &tracked, &mut paths).unwrap());
    }

    #[test]
    fn index_event_without_eligibility_change_is_consumed() {
        let temp = repo();
        fs::write(temp.path().join("kept.txt"), b"ok").unwrap();
        let previous = full_entries(temp.path()).unwrap();
        git(temp.path(), ["add", "kept.txt"]);
        let mut paths = BTreeSet::from([PathBuf::from(".git/index"), PathBuf::from("kept.txt")]);
        assert!(!take_index_eligibility_change(temp.path(), &previous, &mut paths).unwrap());
        assert_eq!(paths, BTreeSet::from([PathBuf::from("kept.txt")]));
    }

    /// A repository with a submodule that has its own submodule, and one that is not checked out.
    fn repo_with_submodules() -> tempfile::TempDir {
        let temp = repo();
        for (repository, submodule) in [("vendor/lib", "deep"), ("", "vendor/lib")] {
            let repository = temp.path().join(repository);
            fs::create_dir_all(repository.join(submodule)).unwrap();
            for directory in [&repository, &repository.join(submodule)] {
                git(directory, ["init", "-q"]);
                fs::write(directory.join(".gitignore"), b"dist/\n").unwrap();
                fs::write(directory.join("file"), b"one").unwrap();
                git(directory, ["add", ".gitignore", "file"]);
                git(
                    directory,
                    [
                        "-c",
                        "user.name=t",
                        "-c",
                        "user.email=t@t",
                        "commit",
                        "-qm",
                        "x",
                    ],
                );
            }
            git(&repository, ["add", submodule]);
        }
        git(
            temp.path(),
            [
                "update-index",
                "--add",
                "--cacheinfo",
                "160000,1111111111111111111111111111111111111111,vendor/absent",
            ],
        );
        fs::create_dir(temp.path().join("vendor/absent")).unwrap();
        temp
    }

    fn paths<const N: usize>(paths: [&str; N]) -> BTreeSet<PathBuf> {
        paths.into_iter().map(PathBuf::from).collect()
    }

    #[test]
    fn full_plan_includes_submodule_files() {
        let temp = repo_with_submodules();
        fs::create_dir(temp.path().join("vendor/lib/dist")).unwrap();
        fs::write(temp.path().join("vendor/lib/dist/out"), b"x").unwrap();
        fs::write(temp.path().join("vendor/lib/untracked"), b"x").unwrap();
        let expected = paths([
            ".gitignore",
            "file",
            "vendor/lib/.gitignore",
            "vendor/lib/file",
            "vendor/lib/untracked",
            "vendor/lib/deep/.gitignore",
            "vendor/lib/deep/file",
        ]);
        let entries = full_entries(temp.path()).unwrap();
        assert_eq!(entries.into_keys().collect::<BTreeSet<_>>(), expected);

        fs::write(temp.path().join(".devsyncignore"), b"vendor/lib\n").unwrap();
        let mut entries = full_entries(temp.path()).unwrap();
        // The developer's global ignore rules may or may not cover this file.
        entries.remove(Path::new(".devsyncignore"));
        assert_eq!(
            entries.into_keys().collect::<BTreeSet<_>>(),
            paths([".gitignore", "file"])
        );
    }

    #[test]
    fn submodule_changes_are_planned_without_a_full_scan() {
        let temp = repo_with_submodules();
        let lib = temp.path().join("vendor/lib");
        fs::write(lib.join("removed"), b"x").unwrap();
        let previous = full_entries(temp.path()).unwrap();
        fs::remove_file(lib.join("removed")).unwrap();
        fs::write(lib.join("file"), b"two").unwrap();
        fs::write(lib.join("deep/file"), b"two").unwrap();
        fs::write(lib.join("added"), b"x").unwrap();
        fs::create_dir(lib.join("dist")).unwrap();
        fs::write(lib.join("dist/out"), b"x").unwrap();

        let kept = retain_relevant_changes(
            temp.path(),
            paths([
                "file",
                "vendor/lib/.git",
                "vendor/lib/.git/index",
                "vendor/lib/deep/.git/index",
                "vendor/lib/dist",
                "vendor/lib/dist/out",
                "vendor/lib/file",
                "vendor/lib/deep/file",
                "vendor/lib/added",
                "vendor/lib/removed",
            ]),
        )
        .unwrap();
        let changed = paths([
            "vendor/lib/file",
            "vendor/lib/deep/file",
            "vendor/lib/added",
            "vendor/lib/removed",
        ]);
        assert_eq!(kept, &changed | &paths(["file"]));
        assert!(!needs_reconcile(temp.path(), &kept));

        let delta = dirty_entries(temp.path(), &kept, &previous).unwrap();
        assert_eq!(delta.keys().cloned().collect::<BTreeSet<_>>(), changed);
        assert_eq!(delta[Path::new("vendor/lib/removed")], None);
    }

    #[test]
    fn git_ignored_devsyncignore_changes_still_reconcile() {
        let temp = repo_with_submodules();
        for repository in ["", "vendor/lib"] {
            let ignore = temp.path().join(repository).join(".gitignore");
            fs::write(ignore, b"dist/\n.devsyncignore\n").unwrap();
        }
        let clone = temp.path().join("dist/clone");
        fs::create_dir_all(&clone).unwrap();
        git(&clone, ["init", "-q"]);
        for path in [".devsyncignore", "vendor/lib/.devsyncignore"] {
            let changed = paths([path, "dist/clone/.devsyncignore"]);
            let kept = retain_relevant_changes(temp.path(), changed).unwrap();
            assert_eq!(kept, paths([path]));
            assert!(needs_reconcile(temp.path(), &kept));
        }
    }

    #[test]
    fn repositories_in_ignored_directories_stay_ignored() {
        let temp = repo_with_submodules();
        let ignored = temp.path().join("dist/clone");
        fs::create_dir_all(&ignored).unwrap();
        git(&ignored, ["init", "-q"]);
        fs::write(ignored.join("file"), b"x").unwrap();
        let changed = paths(["dist/clone/file"]);
        assert!(
            retain_relevant_changes(temp.path(), changed.clone())
                .unwrap()
                .is_empty()
        );
        assert!(
            dirty_entries(temp.path(), &changed, &BTreeMap::new())
                .unwrap()
                .is_empty()
        );
    }

    fn git(root: &Path, args: impl IntoIterator<Item = &'static str>) {
        let status = Command::new("git")
            .current_dir(root)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success());
    }
}
