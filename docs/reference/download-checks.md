# What the checks on downloaded files prove

Two commands download NREL's data: `python -m microgrid.datasets.oedi` (annual tables) and
`python -m microgrid.profiles` (hourly profiles). A **checksum** is a fingerprint of a file's content: any change to the
file gives another one. This page says what the checksums here show, and what they do not.

## What is checked when a file arrives

- The connection is encrypted (HTTPS) and the store's certificate is checked. A redirect is followed only to the store's
  own host.
- The file must have exactly the size that the store lists.
- For a file that was uploaded to the store in one piece, the store publishes an **MD5** checksum, and the file must match
  it.
- For a file that was uploaded in parts, the store publishes no checksum of the content. **Only its size is checked.**

The manifest (`manifest.json` in the data folder) records which of the two it was: `"checked": "md5"` or
`"checked": "size only"`. For an annual table this is in its entry under `store`, for an hourly source file beside its
model's id. Downloads from before 28 December 2026 have no such record and count as "not recorded". They are not
rewritten.

These commands count the files of each kind, in a line that starts with `checked on arrival:`

- `python -m microgrid.datasets.oedi ... --verify`: the annual tables of one state;
- `python -m microgrid.datasets.manifest verify`: everything in the data folder, the hourly sources included;
- `python -m microgrid.profiles`, at the end of a download: the hourly sources of the state.

In the data folder that the first security review looked at, 7,089 of 13,905 hourly source files had no MD5 to compare.
All 324 annual files had one.

## What this proves, and what not

| Question | Answer |
|---|---|
| Did the file arrive as the store sent it? | With an MD5: yes. By size only: a file that was cut off is found, one with other content of the same length is not. HTTPS protects the transfer in both cases |
| Is it what NREL made? | **Not proven.** The MD5 comes from the same store as the file. Whoever could change one could change the other |
| Was the file changed on this computer since? | Shown by the manifest's SHA-256, which is worked out from the download itself. Whoever can change the file can also change the manifest, so this finds accidents, not a forger |
| Is an hourly source file still the one that was used? | Its raw file is deleted, so only a new download can be compared with the recorded SHA-256 |
| Are the figures in it right? | No checksum says anything about that |

A **saved stock table** (`--save-table`) has a digest of its rows, and is refused if they do not fit it. That finds
accidents and careless edits. It does not stop a determined forger, who can work out a new digest, and it does not cover
the texts beside the rows, such as where the data came from. Only building the table again from the downloads does more.
