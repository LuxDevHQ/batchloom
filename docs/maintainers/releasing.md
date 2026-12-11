# Releasing Tidestream

Releases are built and uploaded by `.github/workflows/release.yml` when a `v*` tag is
pushed. Uploads use [Trusted Publishing](https://docs.pypi.org/trusted-publishers/):
GitHub proves its identity to PyPI, so there are no API tokens to store or rotate.

## One-time setup

1. **PyPI organization.** The project lives in the `luxdev-hq` organization on PyPI.
2. **Pending publisher on PyPI.** Signed in as an owner of `luxdev-hq`, open
   <https://pypi.org/manage/account/publishing/> → *Add a new pending publisher* → GitHub:

   | Field | Value |
   |---|---|
   | PyPI project name | `tidestream` |
   | Owner | `LuxDevHQ` |
   | Repository name | `tidestream` |
   | Workflow name | `release.yml` |
   | Environment name | `pypi` |

   After the first upload, move the project into the `luxdev-hq` organization
   (project → Settings → Transfer to organization) if PyPI created it under your user.
3. **Pending publisher on TestPyPI.** Same form at
   <https://test.pypi.org/manage/account/publishing/>, with environment name `testpypi`.
   TestPyPI accounts are separate from PyPI accounts.
4. **GitHub environments.** Repository → Settings → Environments: create `testpypi` and
   `pypi`. On `pypi`, add yourself as a *required reviewer* so every real upload waits
   for a click.

## Cutting a release

1. Update `CHANGELOG.md`: move `[Unreleased]` under the new version.
2. Tag and push:
   ```bash
   git tag -a v0.1.0a1 -m "tidestream 0.1.0a1"
   git push origin v0.1.0a1
   ```
3. Watch the run: wheels for 5 platforms are built and tested, uploaded to TestPyPI,
   installed with `pip` on Linux, macOS and Windows under Python 3.9 and 3.13, and only
   then uploaded to PyPI (after the required-reviewer approval).

A version number can never be reused on PyPI, even after deleting a release. If anything
fails after the PyPI upload, fix it and release the next version.

Pre-release tags (`a`, `b`, `rc`) are skipped by `pip install tidestream` unless the user
passes `--pre` or pins the exact version.

## Dry run

Run the workflow from the Actions tab (*Run workflow*) on any branch: it builds and tests
every wheel and stops before uploading.
