# Contributing

dlgt uses pull requests for all changes to `main`. Create a short-lived branch,
open a draft pull request, and merge only after the required Rust, documentation,
and Cloudflare Pages preview checks pass.

## Development flow

1. Branch from the latest `main`.
2. Make one logical change with small English commits.
3. Open a draft pull request.
4. Review the Cloudflare Pages preview and required GitHub checks.
5. Mark the pull request ready and merge it into `main`.

Cloudflare Pages project `dlgt-preview` is preview-only. It is available at
`https://dlgt-preview.pages.dev` and uses these project settings:

- Production branch: `main`
- Automatic production branch deployments: disabled
- Preview branch deployments: all non-production branches
- Build command: `npm run docs:build`
- Build output directory: `docs/.vitepress/dist`
- Root directory: the repository root

Cloudflare injects `CF_PAGES=1`, which makes VitePress serve previews from `/`.
The official GitHub Pages build keeps the `/dlgt/` base path.

## Release flow

Merging to `main` does not update the official website or publish a binary.
Prepare the release version in a pull request, merge it, and create an annotated
`v<version>` tag from that commit:

```bash
git switch main
git pull --ff-only
git tag -a v0.2.0 -m "Release v0.2.0"
git push origin v0.2.0
```

The tag starts both official publication workflows:

- `dlgt-release` builds the six supported binary archives and publishes the
  GitHub Release.
- `Deploy docs to Pages` publishes that tagged documentation to
  `https://combinatrix.ai/dlgt/`.

Both workflows reject or fail inconsistent releases: the binary workflow checks
that the Cargo package version matches the tag, and the Pages workflow checks
that the tagged commit belongs to `main`.

## Promote tested binaries without rebuilding

1. Complete the normal release checks on the intended commit. Push an
   annotated candidate tag such as `rc.v1.2.3` on that commit. Use a fresh
   version if the candidate commit changes. The candidate workflow uploads
   archives and bundles as Actions artifacts without creating a GitHub Release.
   The attestations are public and recorded in the transparency log.
2. Wait for the candidate workflow to succeed. Check the commit, download
   and test the target archives, and compare their SHA-256 values with the
   run summary. Copy the entire `Promote RUN_ID MANIFEST_SHA256` line from
   that summary as the first line of the annotated version tag message.
3. Push the version tag at that exact commit before Actions artifacts expire.
   For example, with the reviewed values in the shell variables:

   ```sh
   git tag -a v1.2.3 "$commit" -m "Promote $run_id $manifest_sha256"
   git push origin refs/tags/v1.2.3
   ```

The version tag author approves the run and exact set of archive digests.
Protect version tags against unauthorized creation or replacement. The
release workflow checks the run, source and signer refs and commits, target
set, and manifest digest. Any failed check stops promotion. The archives
retain their candidate attestations. The final tag workflow signs the
checksum manifest for existing updaters. Tags without a promotion directive
use the direct build path, so verify the tag subject before pushing.
