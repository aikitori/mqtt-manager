# Releasing

1. Bump `version` in `Cargo.toml`, commit and push.
2. Publish a GitHub release with a new tag `vX.Y.Z` (`gh release create vX.Y.Z --target main`).
3. The [release workflow](../.github/workflows/release.yml) tests, builds Linux and Windows binaries,
   attaches build provenance attestations and uploads the archives with checksums to the release.

To rebuild the assets of an existing release, run the workflow manually with its tag:
`gh workflow run release.yml -f tag=vX.Y.Z`.

## Verifying downloads

```sh
sha256sum -c mqtt-manager-vX.Y.Z-linux-x86_64.tar.gz.sha256
gh attestation verify mqtt-manager-vX.Y.Z-linux-x86_64.tar.gz --repo aikitori/mqtt-manager
```

The attestation proves that the file was built by this repository's release workflow from the tagged commit.

## Windows code signing (SignPath)

Signing is prepared in the workflow and turns on once SignPath is configured. Until then the Windows
executables are unsigned.

1. Apply for the free open-source plan of the [SignPath Foundation](https://signpath.org) with this repository.
2. In SignPath, create a project (e.g. slug `mqtt-manager`) with this artifact configuration, which matches the
   GitHub artifact the workflow uploads (a ZIP with both executables):

   ```xml
   <?xml version="1.0" encoding="utf-8"?>
   <artifact-configuration xmlns="http://signpath.io/artifact-configuration/v1">
     <zip-file>
       <pe-file path="mqtt-manager.exe" />
       <pe-file path="mqtt-manager-tui.exe" />
     </zip-file>
   </artifact-configuration>
   ```

3. Add the GitHub Actions integration in SignPath (trusted build system) and create a signing policy
   (e.g. `release-signing`).
4. In the GitHub repository settings, add:
   - variables `SIGNPATH_ORGANIZATION_ID`, `SIGNPATH_PROJECT_SLUG`, `SIGNPATH_POLICY_SLUG`
   - secret `SIGNPATH_API_TOKEN` (a SignPath CI user token)
5. Publish the next release. The workflow submits the executables, waits for the signature and packages the
   signed files. Approval of signing requests may be manual, depending on the SignPath policy.
