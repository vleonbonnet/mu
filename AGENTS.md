# AGENTS.md - mu

A fork of djcb/mu, the mail index and search, with its Emacs client mu4e. It follows upstream's `master` and adds a few fixes, most of them for MSYS2: `git log --no-merges --author=Valentin` lists them.

## Commands

- `make all test BUILDDIR=DIRECTORY`: builds and tests in a directory outside the checkout, before merging.

## Boundaries

- Do not build in `build/`, and do not run `make install`, to try a change. The user's Emacs loads mu4e from `build/`, and the installed `mu` indexes his mail.
- Never run a new `mu` on the user's mail. Give it a new directory with `--muhome`, and a maildir of `testdata/`.
- Leave private data out of commits and tests: this repository is public.

## Conventions

- Commit each fix alone, so that a merge of upstream conflicts in few places.
