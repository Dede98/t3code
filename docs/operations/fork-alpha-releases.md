# Fork alpha releases

The `Fork Alpha Release` workflow builds a signed macOS arm64 app and an unsigned Windows x64
installer into one prerelease in `Dede98/t3code`. The packaged updater configuration is derived
from the workflow repository, so installed fork builds read future prereleases from `Dede98/t3code`
rather than `pingdotgg/t3code`.

## Configure signing secrets

1. In Keychain Access, open **My Certificates**, select the Apple Development certificate together
   with its private key, and export it as a password-protected `.p12` file.
2. Encode the export without adding it to the repository:

   ```bash
   base64 -i /path/to/apple-development.p12 | pbcopy
   ```

3. In the fork, open **Settings → Secrets and variables → Actions** and add these repository
   secrets:

   - `MACOS_CERTIFICATE_P12`: the Base64 text copied above.
   - `MACOS_CERTIFICATE_PASSWORD`: the `.p12` export password.

4. Delete the local `.p12` export after the secrets are configured.

The certificate, private key, password, signing identity, team ID, and certificate fingerprint must
not be committed. The workflow imports the certificate into a temporary keychain and deletes that
keychain after the run.

The Windows installer needs no secrets.

## Publish an alpha

Open **Actions → Fork Alpha Release → Run workflow** on `main`; other branches build but never
publish. A successful run creates a GitHub prerelease containing the signed DMG, update ZIP, and
`nightly-mac.yml` for macOS, the installer and `nightly.yml` for Windows, and their blockmaps.

A release carries both platforms or is not published. An installed app reads only the newest alpha
tag, and a tag without its platform's manifest is an update error there. If the Windows build is
broken and macOS must ship anyway, run with `windows` off; Windows installs then report update
errors until the next alpha that includes them.

The first fork build must be installed manually from its DMG or installer. Existing upstream builds
keep their embedded `pingdotgg/t3code` update feed; installing the first fork build replaces that
embedded feed. Subsequent fork builds can then be discovered and installed by the desktop updater.

## Test without publishing

Run the workflow with `publish` off to build and verify both platforms without creating a release.
From a branch:

```bash
gh workflow enable fork-alpha-release.yml
gh workflow run fork-alpha-release.yml --ref <branch> -f publish=false
gh run download <run-id> -n alpha-win-x64
```

A test build installed this way updates itself to the next published alpha.

## Install on Windows

- The installer is unsigned. SmartScreen shows **Windows protected your PC**; choose **More info →
  Run anyway**. Smart App Control blocks unsigned binaries outright and has to be off; many Windows
  11 versions cannot turn it back on without resetting the PC.
- Unsigned updates are trusted on the release alone. Whoever can write releases to the fork can
  ship code to every Windows install, so keep that access to the `publish` job.
- The fork build shares its install identity and data with official T3 Code builds. Installing it
  replaces an official install on the same PC and moves it to the fork's feed.
- The installer does not bundle the WSL runtime. The native Windows backend is unaffected; the WSL
  backend needs Node.js and a build toolchain inside the distribution.
