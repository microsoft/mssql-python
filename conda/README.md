# Combined Conda candidate

This recipe combines matching binding, ODBC and RS wheels into **one `mssql-python`
Conda package**. The RS distribution owns the required `mssql_py_core` package and
its private native libraries; the binding wheel must not own them. Pip installs
`mssql-python-odbc` and `mssql-python-rs` as separate companion distributions.
Neither installation requires a separately installed ODBC driver or driver manager.

For consolidated wheel artifacts, the builder first selects bindings matching the
effective target platform and `--python-versions` (or auto-detects versions from
target-compatible bindings). Other Python/platform inputs are ignored before metadata
and RS dependency checks. Selected inputs still require matching versions, ownership,
tags and native compatibility; missing required RS wheels remain fatal.
The builder validates raw wheel core ownership before staging or recipe extraction,
including unrecorded files and wheel spread-path/case aliases. ODBC never supplies
`mssql_py_core`; the selected RS provider (or historical binding) must own every core
file in RECORD. Direct recipe callers must use these validated wheel inputs.
Public and staged wheels also require one canonical root METADATA member, with no
extra nested or aliased metadata. Package audits require binding metadata and exactly
one RECORD for each installed distribution; missing or duplicate ownership records fail.
Low-level binary-format parsers remain independent of package metadata.
These checks inspect all actual METADATA/RECORD/WHEEL candidates before accepting
installed ownership, including case, backslash and normalized-path aliases that a
canonical-only metadata collector would omit. Aliased or orphan entries are rejected,
not normalized into an accepted package.

Archive readers stream ZIP components through the selected zstandard backend (or
stream legacy `.tar.bz2` files) instead of materializing complete TAR components.
Individual files still return bounded byte buffers for the native parsers. Fixed
limits fail explicitly; there is no command-line or environment override:

| Processing budget | Limit |
| --- | --- |
| Archive file / ZIP component bytes | 256 MiB |
| ZIP central-directory read / ZIP entries | 1 MiB / 10,000 |
| Expanded TAR stream, including padding | 1 GiB |
| Cumulative TAR member bytes | 512 MiB |
| Individual member / metadata member bytes | 128 MiB / 8 MiB |
| Cumulative TAR metadata / TAR headers | 64 MiB / 10,000 |
| Zstandard decoder window / frames per component | 64 MiB / 10,000 |

Checks apply before member allocation and while consuming 64 KiB chunks, including
frames without a declared expanded size. The third-party zstandard reader also
receives a bounded frame-structure pass because its streaming API alone accepts
truncated frame endings. ZIP envelopes must use stored or deflate compression;
sparse TAR extensions are rejected before sparse-map processing. Wheel metadata
reads share the ZIP and metadata budgets. These are package-reader limits, not a
claim that runtime wheel downloads or total process memory have the same bounds.

The GitHub audit job installs its complete Linux x64 / CPython 3.11 test-tool closure
from `requirements-audit.txt` with `--require-hashes --only-binary=:all:`.
`requirements-audit.in` records the reviewed direct pins and regeneration commands.
This audit-only lock is separate from the Windows publisher lock; it does not pin
the hosted runner image or every input to the later Conda build.

The `conda-audit` PR gate triggers only for `conda/`, `eng/conda_tools/`, Conda-specific
OneBranch pipelines/steps/jobs, their native/probe/archive/provenance and release tests,
and the workflow itself. General package metadata/version changes and shared wheel-build
infrastructure do not trigger it on their own; mixed PRs with a Conda change still do.
Source-only tests remain current-checkout and blocking. The real Linux CPython 3.11
build/audit uses `fetch-wheels --published-smoke`: PyPI's current published binding
and its exact ODBC dependency (plus RS when required). No smoke versions or hashes
are hardcoded; downloads are verified against PyPI's SHA256 values and actual wheel
metadata/ownership. Source release bumps do not select unpublished smoke inputs.
The selected versions are logged and hash-required requirements are generated per run.
Missing wheels, metadata/dependency or hash mismatches and build/audit failures still
fail the gate; there is no skip or older-release fallback. This published packaging
control does not qualify current-source RS or Python 3.15.

Linux release wheel-test fixtures stage the complete `conda/` directory alongside
`eng/conda_tools/`: the contract suites read publisher inputs and recipe files.
They also stage packaging metadata and runtime-selection helpers, but never the
driver packages, so runtime imports still use installed wheels.
`tests/test_release_build_dependencies.py` reconstructs both Linux fixture layouts
and runs the relocated public packaging, provenance and runtime-selection contracts.
Internal-only performance fixtures are not part of the public test suite.

Run the source-only trigger regressions without a native build, SQL Server, or PyYAML:

```text
python -m pytest --noconftest tests/test_027_conda_release_metadata.py -k conda_audit -q
```

Direct recipe builds must set `MSSQL_PYTHON_VERSION` to the exact selected code-wheel
version before rendering/building. The shared orchestrator derives and supplies it
automatically; omitted input fails recipe rendering instead of choosing a release.
Both native installation and cross extraction require the bulk-copy initializer and
a compatible extension filename. The separate native audits still validate binary headers.
Linux ARM64 builds on the x64 Ubuntu agent require working QEMU emulation. The pipeline
installs `qemu-user`, `qemu-user-binfmt` and `libc6-arm64-cross`, reloads the systemd binfmt
registrations, and checks the enabled aarch64 handler, its emulator and the ARM64 loader.
The handler's interpreter must resolve to the installed emulator; valid Ubuntu 24.04
`binfmt-P` symlinks are accepted, but missing, dangling or different interpreters are not.
On Ubuntu 26.04, `qemu-user-static` is only a virtual package, not an install candidate.
The recipe sets `QEMU_LD_PREFIX` to the cross libc directory when available; failed
Linux interpreter execution stops with an emulation diagnostic, not a missing-wheel
error. Interpreter-free wheel extraction remains restricted to `osx-*` targets.
The ARM64 build runs only after every setup check passes; failed setup skips that leg
without blocking native Linux artifact publication. ARM64 failures still preserve native
Linux artifacts, but a missing ARM64 matrix blocks release.

For RS-dependent bindings, the orchestrator also supplies the derived `MSSQL_RS_VERSION`
and a validated `rs-wheel-cp<minor>.txt` selection in `WHEELS_DIR`. Recipes install or
extract that entire wheel, including private libraries and distribution metadata, before
checking the required core. The selection also supports compatible stable-ABI wheels
without retagging them or executing a cross-target interpreter.
The same selection bytes are retained inside the installed RS `.dist-info` directory
as `conda-wheel-source.txt`: one wheel basename followed by a newline. This identifies
the raw wheel entry in the producer transport receipt; it does not equate raw-wheel
hashes with the final Conda archive hash after Linux relocation.

Use `build --rs-wheel-dir <producer-artifact>/rs-wheels
--rs-version-file <producer-artifact>/dist/mssql-python-rs.version` for RS inputs.
The version file asserts the selected producer's runtime selection against the binding's
exact dependency, not a new release-version setting. The producer's `transport.json`
records `distribution_version`, `index_url`, `version_override` and individual
`wheel_sha256` values. Released runtimes use PyPI; an explicitly selected `.devN`
version uses the public `mssql-rs_Public` Python index. Conda consumers validate this
receipt and use staged producer bytes, not a fresh download using their checkout's
pin or `MSSQL_PYTHON_RS_VERSION`. No NuGet package or transport pin is required.
Release validation rejects any receipt with `version_override=true`, including
an override equal to the committed stable pin. Such artifacts remain test-only.

Published historical bindings that declare no RS dependency are accepted only when their
payload and RECORD own the core initializer and native extension. They produce an explicit
**historical embedded-core / NOT current-source RS qualification** diagnostic. A supplied
RS source assertion, malformed RS declaration, or missing required RS wheel cannot fall back
to that profile. Equal binding version strings do not establish equal payload contracts.

This is a temporary candidate, not an announcement of public channel availability.
Obtain the exact candidate archive/channel from its owner and install into a new
Conda environment. Activate it and select the same interpreter/kernel in your IDE
or notebook. Application imports and the public API remain unchanged. Use Conda
for upgrades; do not overwrite Conda-owned driver files with pip.

Linux requires **glibc >=2.34** for the complete native payload, including the
bulk-copy core, even when the binding wheel has a lower platform tag. Do not force
installation on older glibc. This does not change the separate PyPI support claim.
The current RS transport's `manylinux_2_34` inputs link OpenSSL 3 and match the existing
`openssl >=3,<4` dependency; its `manylinux_2_28` inputs link incompatible OpenSSL 1.1.
The RS core and private Linux driver receive their own exact relative RPATH climbs to
the environment's `lib` directory. They are not ODBC Driver 18 distro trees and are not
deduplicated with the separate ODBC wheel's payload.
macOS retains its external Homebrew/MacPorts OpenSSL prerequisite for encryption;
Conda OpenSSL alone does not satisfy the driver's system-path lookup.

The release goal is the matching PyPI release's public API and supported feature
behavior on all 29 ordinary CPython variants: 3.11-3.15 on win-64, linux-64,
linux-aarch64, osx-64 and osx-arm64; 3.12-3.15 on win-arm64. Free-threaded CPython
(including `cp315t`) and musllinux are not Conda targets. No silent removal of
required native functionality is acceptable. Optional features require their
corresponding dependencies; Windows ARM64 PyArrow availability remains a blocker
to qualifying those features, not permission to drop them.

These guards are **not full-matrix parity certification**. Native target execution,
SQL, certificate-verified TLS, authentication, bulk-copy and optional-feature tests
remain required before release. Cross-build/static checks and a DB-less driver
load do not establish those results. Applicable OS, certificate and authentication
configuration remain external prerequisites.

Use only organizationally approved channels and handle applicable terms separately;
the Windows ARM64 3.12-3.14 dependency profile includes Anaconda `defaults`. Before unattended
Windows ARM64 builds, agent owners must use approved provisioning to put a disposable
Conda installation on `PATH`, with applicable channel terms handled for the job's
execution identity. The orchestrator's automatic Miniforge installation does not
establish that approval. If Conda enforces terms that have not been handled, the build
or verification solve stops with Conda's diagnostic; provision the prerequisite before
running again. Automatic acceptance, including an inherited
`CONDA_PLUGINS_AUTO_ACCEPT_TOS` opt-in, remains disabled.

Windows ARM64 3.15 uses `microsoft`, then `conda-forge`, for both build and verification
(after the local verification channel), without `defaults`. Older targets retain their
existing channel policies and the ARM64 3.12 manual ABI pin. The blocking full dependency
solve remains; every 3.15 package must pass the `python_abi 3.15.* *_cp315` native audit.

Windows builds pass the package target through conda-build's `target_platform`
variant, leaving its build process native (win-64 on the x64 agent). Only that
command's environment removes `CONDA_SUBDIR`, avoiding the ARM64 `/machine`
launcher on Windows Server 2022. Verification keeps `CONDA_SUBDIR=win-arm64`
for both target environment creation and the full dependency dry-run.

POSIX steps pass the requested Python matrix through `MSSQL_CONDA_PYTHON_VERSIONS`
so the shared `PYTHON_VERSIONS` pipeline variable cannot replace it. Custom subsets
and empty-input wheel auto-detection remain supported.

### Python 3.15 packaging

Conda-forge's Windows Python 3.15 declares `lib/python/site-packages` instead of
`Lib/site-packages` ([layout change](https://conda-forge.org/blog/2026/09/03/python-315/)).
The Windows recipe uses the target's `SP_DIR` for binding/RS/ODBC extraction, with
matching native and installed-metadata checks. Windows legs containing 3.15 use
**conda-build 26.9.1** for all requested variants: its
[26.9.0 fix](https://github.com/conda/conda-build/releases/tag/26.9.0) reads
`python_site_packages_path` from the target Python record, including cross builds.
25.x computes the old Windows path even for 3.15. Other legs retain `conda-build<26`;
the publishing toolchain is unchanged. The existing RS 0.3.0 stable-ABI selection and
ODBC `py3-none` wheels need no version change. PyArrow stays optional; no speculative
`libpython` dependency or change to the Unix OS floors is introduced.

Run this existing build workflow only in a disposable isolated installation: shared-environment
ownership hardening is outside this change. Publication/provenance tooling is included
alongside this native/tooling foundation; see the
[release status and qualification caveats](../README.md#installation).
Neither this native-packaging change nor validate-only success authorizes production
publication.

## Maintaining the build tools

The internal `eng/conda_tools` package separates archive I/O (`archive.py`), native
compatibility policy (`contracts.py`), binary facts (`formats/elf.py`, `pe.py`, and
`macho.py`), and the shared audit lifecycle (`audit.py`). Command arguments and
human-readable reporting live in `__main__.py`. Conda provisioning and process
execution live in `environment.py`; `build.py` sequences wheel selection, building,
auditing and staging; `verify.py` keeps installed-package probes isolated.
Release matrix and Python-admissibility policy live in `release.py`, recorded
Azure DevOps source checks in `provenance.py`, source-bound component inputs and
public wheel fetching in `inputs.py`, and staged publication/recovery in `publication.py`. Both release
and native auditing use `archive.py`; release validation retains its stricter
container and index rules rather than weakening them to the generic audit policy.

Each `.conda` component reader requires exactly one matching `info-*.tar.zst` or
`pkg-*.tar.zst` entry. Missing components and additional matches, including duplicate
ZIP entries with the same name, are rejected before decompression.

Run the module commands from the **repository root**, followed by the existing
build or audit arguments:

```text
python -m eng.conda_tools build --help
python -m eng.conda_tools elf --root <package-directory>
python -m eng.conda_tools pe --root <package-directory> --subdir win-arm64
python -m eng.conda_tools macho --root <package-directory> --subdir osx-arm64
python -m eng.conda_tools validate --root <package-directory>
python -m eng.conda_tools provenance
python -m eng.conda_tools promote --help
python -m eng.conda_tools fetch-wheels --help
python -m eng.conda_tools probe-driver
```

These replace the old standalone audit, build, and release scripts. They require the source
checkout; the internal tools are not installed in the driver wheel. If Python
reports `No module named 'eng'`, run from the checkout root rather than an installed
driver environment. Build callers set the tooling subprocess's working directory
explicitly, without changing `PYTHONPATH` or the parent working directory.
Static audits do not import the driver. Runtime verification remains in separate
processes from a neutral working directory, with the required core loaded
independently before API probes.

`provenance` uses the existing release pipeline environment and read-only job-token
access. `promote --check-local-only` needs neither a publishing token nor an
Anaconda client; actual publication and recovery require restricted credentials and
the shared protected release stage described below. Module placement is not a new
authorization boundary. The PowerShell upload process deadlines, attempted-file
tracking and process-tree termination remain in their pipeline tasks.
Network publication and recovery require an explicit nonblank `ANACONDA_API_TOKEN`,
not an ambient or cached login. The publishing task removes `BINSTAR_API_TOKEN`
only from its process and children so the CLI uploader uses the same reviewed credential.
User/machine environment settings and saved credentials are not modified.

The `PublishConda` job pins the Windows 2022 image to
`onebranch.azurecr.io/windows/ltsc2022/vse2022@sha256:989020a7f347552ad8679ce400e00f54eaa160741e4cb02ecc81af94e44a911f`
instead of the moving `latest` tag. This candidate was resolved by successful
OneBranch managed release runs
[201172](https://dev.azure.com/SqlClientDrivers/mssql-python/_build/results?buildId=201172)
and [201378](https://dev.azure.com/SqlClientDrivers/mssql-python/_build/results?buildId=201378)
on host-image version `20261214.1.170709701`. Their container initialization took
about 14 and 78 seconds respectively; the latter included a Docker-start retry.
The non-publishing, managed NonOfficial
[bootstrap diagnostic 201396](https://dev.azure.com/SqlClientDrivers/mssql-python/_build/results?buildId=201396)
then initialized this digest in 25.49 seconds on a Central US Windows 2022 worker
with the same host-image version; Docker reported the image already up to date.
The unchanged publisher bootstrap passed its CPython 3.13.18 Windows x64,
prefix/stdlib/SSL, fresh-venv, hash-locked proxy installation, dependency and pinned
client API/CLI checks. The network-isolation `Enforce` task succeeded with
`Permissive`, `CFSClean`, `CFSClean2` and `CFSClean3` policies; this does not establish
equivalence to the official release policy. No Anaconda authentication or
publication was attempted. These observations do not guarantee cache availability
or cold-pull performance on another worker, nor validate the full official release
path. The candidate still requires the complete official false-token Conda
rehearsal before production adoption; do not compensate with a longer timeout or
weaker checks.
The publisher requires the pinned image's existing
Python 3.13 with a Windows x64 dependency lock; the separate validation job remains
on Python 3.12 with its own lock. Package versions stay pinned, but native wheel
hashes are specific to each interpreter target. A replacement image digest must
pass the same false-token rehearsal before adoption. Build and PyPI images are
unchanged.
The official Windows publisher invokes this image's existing interpreter by its
full path: `%LOCALAPPDATA%\Programs\Python\Python313\python.exe` (the account's
LocalApplicationData special folder, not a PATH search). It requires CPython 3.13
Windows x64, without unnecessarily pinning the patch version. Before creating any
environment, it checks executable/prefix/base-prefix coherence and required
SSL/native, encoding, venv and XML module ownership. A missing or unusable image
interpreter fails explicitly; there is no automatic installation, uninstall,
registry repair, runtime download or fallback to another interpreter.

The bootstrap creates a unique job-owned venv under `Agent.TempDirectory` and
verifies that it belongs to the checked image interpreter. Only that venv's absolute
path is passed to the publishing task through a read-only task output. Dependencies
use the publisher's target-specific hash lock and explicit package-feed-proxy `--index-url`
with pip's `--isolated` mode. Both production and rehearsal use this same code.

On `refs/heads/main`, successful completion of `Build-Release-Package-Pipeline`
automatically starts an Official `Conda-Build-Pipeline` run. This resource trigger
waits for the entire upstream pipeline, not just an individual stage, and retains
the exact triggering wheel producer run through `buildPipeline.runID`.
An Official Conda build does not by itself make its input wheels production-eligible.
The release provenance gate checks the recorded wheel run's effective Official mode
(including scheduled Official runs), enabled SDL and Windows signing settings, and
completed/succeeded timeline evidence for every recorded platform build job: wheel
ESRP malware scans and Component Governance, plus Windows native malware scanning,
signing, Authenticode verification and signed-wheel verification. The ODBC wheel scan
is also required. Missing, skipped, failed or mismatched evidence blocks production;
non-publishing validation reports the ineligibility without granting publication.
Automation stops after the Conda build: `Conda-Release-Pipeline` remains manually
queued, with no build-completion trigger for release, rehearsal or publication.
Direct CI and PR triggers remain disabled on both Conda pipelines. The build-trigger YAML
must be present in the ADO repository's configured default branch, with the existing
pipeline-resource authorizations in place, before automatic Conda builds can run.

With `publishToConda=false` (the default), the release pipeline now rehearses the
publisher instead of only printing an upload plan. Both modes use the Official
template, Windows 2022 managed container, network isolation, independent producer
download, Python 3.13 bootstrap, hash-locked dependencies and metadata/native audits.
The publisher checkout explicitly uses `path: s`, matching OneBranch's injected
checkout so the lock, Python modules and artifacts share `Build.SourcesDirectory`
on the host and in the container; restricted task commands remain enabled.

Rehearsal omits `Anaconda Publishing` and its production lock, marks the job
nonproduction and uses a newly generated invalid token, never a supplied or cached
credential. After all shared gates pass, the pinned client makes only an authenticated
`GET https://api.anaconda.org/user`. Redirects are disabled, with enforced 15-second
connect and 60-second read timeouts. The expected result is a **failed task** with
`EXPECTED_REHEARSAL_AUTH_REJECTION` and HTTP 401. Network/TLS/setup errors, other HTTP
statuses and unexpectedly accepted credentials are failures, not successful rehearsals.
No rehearsal path can reach upload, promotion or cleanup. This tests the authentication
boundary, not valid-token authorization or successful publication/recovery.

To rehearse a reviewed PR branch, queue the existing release definition with that
exact branch/commit, `publishToConda=false` and the intended recorded Conda producer
run. Inspect actual hosted logs through the expected rejection; a compiled preview
or a local interpreter check does not establish hosted image/venv/dependency coverage.
Resource or policy denials must be resolved by the owner, never by weakening the
production checks. `publishToConda=true` retains the main-branch provenance guard,
publishing credential group and shared exclusive lock.
The old upload-plan-only task and duplicate interpreter selection in the validation
job are removed. Superseded MSI cleanup and temporary installer diagnostics are removed;
the short base-library check remains. Independent publisher artifact rechecks are retained.

Only trusted, reviewed release revisions may be queued, including rehearsal feature
branches: their YAML and Python run with `System.AccessToken`. YAML provenance checks
cannot sandbox an untrusted queued revision or protect that token from it. Administrators
must restrict pipeline editing/queueing and source access, minimize the job identity's
permissions, and separately protect publishing credentials. A dry run omits the publishing
credential group; it is not token-free execution.

Before authorizing production use of `Anaconda Publishing`, its resource owner must
configure an ADO [Branch control check](https://learn.microsoft.com/en-us/azure/devops/pipelines/process/approvals?view=azure-devops#branch-control)
on that variable group in **Pipelines > Library > Approvals and checks**:
allow only `refs/heads/main`, require branch protection, and fail when protection
cannot be verified. This resource-side check applies to every consuming stage and
pipeline, including the branches of linked producer runs; feature-branch publication
must fail before the stage receives the publishing credential. Preserve existing
permissions and approvals, and restrict permission to administer or bypass the check.
Do not grant broader pipeline access as part of configuring it.

The existing `publishToConda` condition omits this group for rehearsal runs, so
trusted feature-branch rehearsal remains separate from credentialed publication.
Neither a checkout-local branch check nor a secondary pinned checkout can replace
the resource-side control: editable YAML could bypass either. These external checks
are not installed by this repository; production must remain unapproved until the
resource owner verifies their configuration and enforcement. Branch control does
not provide the separate exclusive publication lock.

### Publication serialization

The resource owner must also enable the native **Exclusive lock** check on the same
`Anaconda Publishing` variable group. Production selects `lockBehavior: sequential`
on the enclosing `CondaRelease` stage; this setting orders waiting runs but does not
create the external check. The lock spans validation, staged uploads, the initial
label snapshot, promotion, rollback and staging cleanup until the stage ends.
All publishers and recovery paths for `microsoft/mssql-python` must consume that
same resource, across versions and target labels; separate groups would not serialize
them. Keep the group and lock behavior absent from rehearsal runs.

Recover by rerunning the original protected release stage with its original artifact
inputs, preserving the build-specific staging label and reacquiring the shared lock.
Do not run mutating `promote` or `--cleanup-staging` commands outside that protected
stage: the Python helpers do not acquire an ADO resource lock themselves.
After uncertain writer termination, first confirm the writer has stopped; a native
lock does not terminate orphaned processes or repair interrupted remote operations.
Inspect check configuration and compiled stage wiring separately from run-time lock
acquisition; configuration readback alone is not evidence that a run holds the lock.

The release pipeline resolves AUTO from the **recorded upstream wheel commit**, not
the release checkout or a latest-version lookup. It cross-checks binding setup/runtime
versions and reads ODBC and, when explicitly required by that source, RS distribution
versions. Source analysis reads the clean `X.Y.Z` RS pin without executing the
runtime-selection helper or consulting the consumer's environment override.
Missing or ambiguous source declarations
fail rather than select a historical profile. A supplied binding version is only an
assertion against this resolved version.

Both readiness and the credentialed job use `validate --release-versions` to read the
verified `RELEASE_VERSIONS` JSON from the environment. This avoids passing JSON quoting or empty arguments
through Windows PowerShell. Explicit JSON may also follow `--release-versions` in
source-only controls. With this flag, absent versions fail closed. Without it, `validate`
remains the metadata/matrix-only inspection command and makes no source-input claim.
The source-bound gate checks each installed component's METADATA and RECORD ownership,
the binding's exact dependency pins, and the selected RS filename/WHEEL tags against
`rs-transport.json`. Raw wheel/transport hashes remain input evidence; relocated
installed native files are checked by the native audits, not falsely compared with raw
wheel hashes. The receipt must name the verified RS distribution version and its
release/development index; a receipt cannot override the verified source version.
No numeric RS build ID is inferred from a version suffix.
Release and native auditing also check all installed core paths, not only RECORD-filtered
members. This detects unowned or cross-owned additions; it cannot recover file origin
after an overwrite of an already owned path, which is why the raw pre-extraction gate
is required.

By default, `fetch-wheels` uses exact current maintained versions, hash-required binary-only PyPI
downloads, and actual wheel metadata/ownership. Pip selects for its executing interpreter;
the requested Python/platform must match the binding, ODBC and selected RS wheel tags
before the command accepts the inputs. These arguments validate the download, rather
than enabling cross-target pip resolution. An authentic published embedded-core
binding is explicitly reported as a **historical published packaging control, not
current-source RS qualification**. An RS-dependent published binding requires its exact
provider and selected pin; unavailable releases, malformed declarations, or mismatches
fail with no older-version or TLS fallback. Public availability does not gate the
recorded ADO artifact path. Neither a public input check nor static archive checks
establish installed SQL/runtime qualification.
Only the explicit `--published-smoke` option selects the published inputs above;
production, provenance, preflight and release/publish version selection are unchanged.

The driver-load probe's sole implementation is
`eng/conda_tools/driver_load_probe.py`. It separates native connection execution,
pure outcome classification and command reporting with typed interfaces.
Verification runs that file by absolute path with the target environment's Python.
Its standard-library-only bootstrap does not require `eng` to be installed there,
so the tooling namespace does not weaken installed-package isolation.
The `probe-driver` module command is a convenience diagnostic in the calling
interpreter, not a substitute for this neutral-directory installed-package check.

The files remaining under `conda/` are the conventional recipe entrypoints,
metadata, documentation and line-ending configuration. Shared Python-index download,
runtime-selection and output-safety utilities remain under `eng/scripts` because
non-Conda native build/development workflows also use them; Conda reuses those
implementations rather than keeping private copies.
