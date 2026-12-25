# AGENTS.md

Guidance for working in this repository.

## Project

`darkpyonix` (repo `DarkPyonix/darkpyonix`, checked out as `darkpyonix-core`) is the
DarkPyonix kernel stack:

- `darkpyonix/kernel/`: the **Python `darkpyonix` package**. The folder is named `kernel`, but
  its contents ARE the package: the build maps the folder to the import name `darkpyonix`
  (`pyproject.toml`, hatchling `sources`). Standard library only, runnable by any Python 3.8+
  interpreter without installation. Two layers share the folder:
  - the **file-bound kernel**: the private modules `_server.py`, `_executor.py`,
    `_protocol.py`, ... and `__main__.py` (`python -m darkpyonix`). One kernel per source file,
    independent of any manager;
  - the **runtime API** that notebook files import (`darkpyonix.markdown`,
    `darkpyonix.params`, `darkpyonix.binding`, ...) and the `format/` subpackage (notebook
    parser). `import darkpyonix` never imports the kernel-process modules.
- `darkpyonix/manager/`: the **kernel manager** and the `darkpyonix` CLI, a Rust workspace
  (INTENT D10). A disposable HTTP front for kernels. It discovers running kernels, launches
  new ones, and serves the kernel access API to IDEs, agents and the shared notebook (ash); it
  does not host ash. It embeds the Python package sources from `darkpyonix/kernel/`.
- `darkpyonix/hub/`: `darkpyonix.dev`. Rendezvous (address directory) for machine-to-machine
  connections, GitHub sign-in, HTTPS names, and hosting of the official darkpyonix-ash viewer.
  It runs no relay; the user's own main server relays over letify-link (INTENT D23).

The rest of the product lives in sibling repositories: `darkpyonix-ember` (IDE and agent
workbench, which also carries the notebook renderer extensions for VS Code and IntelliJ) and
`darkpyonix-ash` (shared WASM notebook). `docs/ARCHITECTURE.md` shows how they fit.

Documents:

- `PROJECT.md`: scope, milestones, open questions.
- `docs/INTENT.md`: why, decisions (D1…), rejected alternatives.
- `docs/SPEC.md`: requirements (`FR-*`, `NFR-*`, `PR-*`) with acceptance criteria.
- `docs/ARCHITECTURE.md`: processes, discovery, data flow across all DarkPyonix components.
- `docs/PROTOCOL.md`: the kernel wire protocol (discovery datagrams and control frames).
- `docs/FORMAT.md`: the `.py` / `.pynb` notebook file format.
- `docs/api/*.openapi.yaml`: the HTTP APIs. `docs/api/index.html` renders them.
- `darkpyonix.mermaid`: the class diagram of the object model.

## Repository root

The root holds exactly these entries:

- `.gitignore`: ignored paths.
- `.github/`: CI workflows (when present).
- `AGENTS.md`: these working agreements.
- `LICENSE`: Apache-2.0 (user decision 2026-10-03: core and ember are Apache-2.0, ash stays MPL-2.0).
- `PROJECT.md`: scope, milestones, open questions.
- `README.md`: what the project is and how it is laid out.
- `darkpyonix.mermaid`: the class diagram of the object model.
- `darkpyonix/`: the product code, exactly three folders: `kernel/` (the Python `darkpyonix`
  package: runtime API and kernel), `manager/` (Rust manager and CLI) and `hub/`
  (`darkpyonix.dev`: the Cloudflare Worker).
- `docs/`: INTENT, SPEC, ARCHITECTURE, PROTOCOL, FORMAT and the OpenAPI files.
- `pyproject.toml`: the Python package and pytest configuration.
- `tests/`: the Python test suite. `tests/conftest.py` links `darkpyonix/kernel` as
  `.scratch/src/darkpyonix` and puts `.scratch/src` on `sys.path` (and `PYTHONPATH` for the
  bare interpreters it spawns), because the folder name differs from the import name.

**Do not add a top-level folder or file without the user's approval.** Propose what you want
to add and why, explain why no existing directory fits, then wait for the answer. Ignored
local work areas (`.scratch/`, `.claude/worktrees/`) are not part of the tree.

## Spec Driven Development

1. **SPEC is the source of truth.** Find the SPEC ID before implementing a behavior. If none
   exists, add or amend the SPEC first, in its own commit.
2. If code and SPEC disagree, fix the code. If the SPEC is wrong, fix the SPEC first and say why.
3. Decision changes go to `docs/INTENT.md` first, then SPEC, then code.
4. When a requirement's acceptance criteria are verified, update its status
   (`Draft` → `Agreed` → `Done`) in the same change that proves it.
5. **The OpenAPI files are part of the SPEC.** An endpoint that is not in
   `docs/api/*.openapi.yaml` does not exist; a test compares the served schema with the file.
6. `darkpyonix.mermaid` is updated in the same change that adds or renames a class it shows.
7. Project docs (README, PROJECT, INTENT, SPEC, ARCHITECTURE, PROTOCOL, FORMAT) are written
   in Korean. Code, code comments, OpenAPI descriptions and this file are in English.

## Test Driven Development

1. **Red, green, refactor.** Failing test first, then the simplest change, then clean up.
2. **Name tests after the requirement**: `test_fr_k3_second_kernel_for_same_file_is_refused`.
3. **No production change without a test that would have caught its absence.**
4. The test and the code that makes it pass go in the same commit; every commit is green.
5. Test through the public surface: the CLI, the HTTP API, the kernel wire protocol, and the
   runtime API a notebook imports. Do not assert on internals the SPEC does not describe.
6. Kernel tests run against every interpreter available on the machine (`NFR-K1`), not only
   the one running the test suite.

## No legacy or interim code

Owner, 2026-11-29: "레거시 코드들 임시로 남겨둔것들 있던데 왜 일을 그딴식으로 하는거야? 이번에 정상적으로
바로잡도록 하고, 그딴식으로 작업하게 허용한 규정 메모리 문서 전부 리바이즈 진행해".

1. **Nothing temporary merges.** No legacy, interim, transitional, compatibility or parallel code
   path, no "kept for now", no "removed in a later PR". A migration deletes the old path in the
   same PR that adds the new one.
2. **Toolkit bugs are fixed in the toolkit.** A bug in compose-rust, dioxus-compose or
   compose-multiplatform-core-extended gets an issue there and is fixed there first. No workaround
   for it merges in the code that uses the toolkit; that PR waits for the fix or lands with the new
   pin. When a fix ships, the code that waited is cleaned in the next PR and checked on a display
   then, never "kept until checked".
3. **No stand-ins for a missing part.** A screen or client whose server side is missing gets the
   server side built (SPEC first), not a local or demo stand-in in production code.
4. **Old data formats** are migrated once, on read, by a tested migration that has a removal
   date in the SPEC; no field is kept only "for backwards compatibility".
5. Plans and reviews reject any step that schedules a leftover. An existing marker of this kind
   (`TODO(server)`, `TODO(<toolkit>#N)`, "workaround kept until", "legacy", "transitional") is a
   bug to fix, not a convention to copy.

## Hard constraints (INTENT)

Never introduce anything that violates these. If a task seems to require it, stop and ask.

- **The kernel and the runtime API import the standard library only.** No third-party import
  at module level or inside functions on the kernel's own code paths. User code may import
  anything; the kernel may not.
- **The kernel must run on Python 3.8 through the newest release** from source, without being
  installed in that interpreter. No syntax or stdlib API newer than 3.8 in kernel code.
- **A kernel never depends on a manager being alive.** Managers come and go; kernels stay.
- **One live kernel per file per machine.** Enforced by the kernel itself, not by a manager.
- **Stopping is interrupting.** DarkPyonix tools never kill a kernel to stop a run. Killing is
  an explicit, separately named operation.
- **A notebook file stays valid Python** and behaves the same under `python file.py`.
- **No pickle, no eval of anything received over the wire.** Frames are JSON.

## Where files go

1. **Everything this project makes stays inside this repository**: worktrees, experiments,
   probes, scratch files, test kernels, build outputs, downloads.
   Not `/tmp`, not a directory beside this checkout, not the home directory.
2. Where inside:
   - worktrees: `.claude/worktrees/<name>/` (ignored by git);
   - throwaway work, probes, downloads, test run directories: `.scratch/<name>/` (ignored);
   - Rust build output: `darkpyonix/manager/target/` (ignored);
   - experiments worth keeping: ask first (see "Repository root"); there is no top-level
     `experiments/` folder.
3. The one exception is what the product itself writes at run time on a user's machine
   (`~/.darkpyonix/`, `__runs__/` beside a notebook). Tests point those at `.scratch/`
   through `DARKPYONIX_HOME` instead of writing to the real home directory.
4. If a task seems to need a path outside the repository, ask first.

## Sub-agents and builds

- **Coding, research and documentation sub-agents never build** (`cargo build/test/clippy/run`,
  or anything that compiles Rust such as `maturin`).
- **Builds and tests go to one temporary builder sub-agent** that does only that job. Run one
  builder at a time, with `CARGO_BUILD_JOBS=2`. The session (the leader) never builds itself, so
  it stays free for other work. (User rule, 2026-10-03: "빌드 작업 니가 직접 하지 말고 서브
  에이전트 하나 임시로 만들어서 개한테 시켜야지", "니가 작업 붙잡고 있으면 다른 일들도 진행이
  안되잖아".)
- When no builder is used, push the branch and let CI run it.
- Never share one `CARGO_TARGET_DIR` between worktrees: path crates from different worktrees
  overwrite each other's artifacts.
- Python test runs are allowed in sub-agents; keep them inside `.scratch/` and kill every process
  they start.

## Git

- Branches: `develop` (integration, where work lands) and `main` (protected, default). The
  remote keeps only `main`, `develop` and `release` as long-lived branches.
- Work branches are named `feat/<topic>`, made off `develop` in a worktree under
  `.claude/worktrees/<name>/`.
- **A branch lives until its work is done, and is deleted in the same step** (owner,
  2026-12-14, after finding 148 branches in the Ember repository: "합쳐지면 바로 바로
  지우라고 했지?"; same rule as thisisthepy's repositories). Only `main`, `develop` and
  `release` are standing branches.
  - Merge with `gh pr merge --delete-branch`. In the same step remove the local branch, its
    worktree and every build output made for it (its `target/`, `build/`, scratch folder).
    Work is not finished while any of these remain.
  - A pull request closed without merging: its branch is deleted when it is closed, with the
    reason in a closing comment (superseded by #N, landed through #N, decided against).
  - A CI, train or probe branch, here or on a fork used only to run CI, is deleted as soon as
    its run has been read.
  - No archive tags for deleted branches. A closed pull request keeps its commits on GitHub.
- **No work branch is left behind** (owner, 2026-12-14: "담당이 바뀌거나 사용 상한으로
  멈추면서 중간에 손을 놓은 경우는 발생해서는 안되는거야"). Every pushed work branch has an
  open pull request (a draft while unfinished) that says what is done and what is left. When a
  worker stops, runs out of budget or hands the work to someone else, the pull request is updated
  with that state and the next owner named, in the same step. Splitting work into several
  branches that are then folded into one is not done; when it happens, the folded branches are
  deleted when the combined pull request opens. A branch older than a day with no pull request
  is a finding the leader's hourly check fixes: landed, given its pull request, or deleted.
- **Push right after every commit.** Never push to `main` directly. Force-push only with the
  user's confirmation.
- **Outside repositories need the owner's approval.** No issue, comment, pull request or fork on
  a repository outside the DarkPyonix, thisisthepy and LogitAI organizations (for example
  DioxusLabs/blitz) without the owner's explicit approval, asked through the leader first. An
  upstream bug stays as our own issue, patch and SPEC note until the owner approves posting
  (owner, 2026-12-12).
- **New features:** search issues first
  (`gh issue list -R DarkPyonix/darkpyonix --state all --search "<keyword>"`). If none fits,
  write one with completion criteria. Commit on a feature branch off `develop`, push, and open
  a PR into `develop` with `Closes #<N>` in the body. Merge only through that PR.
  `develop` is not the default branch, so close the issue by hand after merging:
  `gh issue close <N> --comment "Landed via #<PR>"`.
- Doc-only changes may be committed on `develop` and pushed directly.
- Subject format `<Type>: <imperative summary>` with `Feat`, `Fix`, `Refactor`, `Docs`,
  `Test`, `Chore`. Reference SPEC IDs when relevant.
- **No `Co-Authored-By` trailer and no "Generated with" line** in commits or PR bodies.
- One logical change per commit. Do not commit `.DS_Store`, `__pycache__`, `.scratch/`,
  `__runs__/` produced by tests, or local databases.

## Issues

Owner, 2026-12-26, after finding 182 open issues, dozens of them already landed: "왜 자꾸 이슈
관리가 똑바로 안되는거야? 너의 규정에 문제가 있는거같은데". `develop` is not the default branch, so
GitHub never closes an issue when a pull request merges into it.

1. **An issue is closed in the step that merges its work.** Whoever merges runs
   `gh issue close <N> --comment "Landed via #<PR>"` for every issue the pull request closes. The
   merge is not finished while one of them is open.
2. **`Closes` means every criterion is met.** Write the keyword before each number
   (`Closes #1, closes #2`). A pull request that does part of an issue says `Refs #<N>`, and the
   merge step comments on the issue with what is left.
3. **An issue that waits only for a check** (a display, a device, the owner) says so in its last
   comment, with who checks and how.
4. **One issue per outcome.** Search open and closed issues first. The same work on several
   platforms or harnesses is one issue with a checklist.
5. **The leader's hourly check counts issues too**: open issues, and open issues whose pull
   request has merged. The second number is brought to zero each time: closed, or commented with
   what is left.

## CI names


- **Development CI runs only by explicit dispatch, one run at a time** (owner, 2026-11-14).
  Only the leader dispatches `ci.yml` on the latest ref; teammates ask the leader. Batch suites
  and changes into one run. The `dev-ci` group lets a running run finish and replaces a queued
  run with the newest dispatch. Release, tag, release-sync, publishing and Pages triggers remain.

Workflow files and names are the same in every thisisthepy and darkpyonix repository, so a
status check means the same thing wherever it appears (owner-approved, 2026-10-04):

- `test.yml`, "Test": the development quality gate, called by ci.yml.
- `release-sync.yml`, "Release sync": develop to release, through
  `.github/scripts/release/sync-release.sh`; a pull request then takes release to main.
- `publish-pypi.yml`, "Publish to PyPI": a published GitHub Release uploads the package.
- `pages.yml`, "Pages": the guide site.
- `test-<target>.yml`, "<Target> test": a special check for one target.

Job names are short sentence-case statements of what the job does ("Rust manager", "Hub
worker", "Deploy the guide"); a matrix job is "<what> (<os>)" or "<what> (<os>, <version>)",
such as "Python (ubuntu-latest, 3.8)". A job with the same role carries the same name in every
repository. Renaming a job renames its status check, so the owner re-selects main's required
checks.

## Verification

- A milestone is complete only when its SPEC acceptance criteria pass. Report failures with the
  actual output; never mark an item `Done` on assumption.
- Performance claims (startup time, per-output overhead, discovery latency) need measured
  numbers recorded next to the SPEC item.
