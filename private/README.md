# Private files

Put files here that must never be committed: meter readings, utility bills, a list of your own places, results made from
them. Git ignores everything in this folder, whatever its name or ending, except this page.

- The commands refuse to write into the repository, this folder included. Add `--allow-in-repository` to use it.
- Ignored is not locked away: anyone who can open the repository folder on this computer can read these files, and so can
  a backup or a shared drive that has it. `git add --force` still commits them.
- For anything sensitive a folder outside the repository is better.
