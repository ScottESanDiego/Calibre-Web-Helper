# Calibre-Web-Helper

Calibre-Web-Helper adds EPUB and KEPUB files to an existing Calibre library from the command line. It can also place books on existing shelves. The tool defaults to Calibre-Web-NextGen. Pass the global `--legacy` flag when using stock Calibre-Web.

## Examples

### Add a book to an existing shelf

This command adds one EPUB to the library and places it on `KoboMelissa` for the user `melissa`:

```sh
calibre-web-helper \
  --metadata-file calibre-library/metadata.db \
  --appdb-file config/app.db \
  --epub-file /path/to/book.epub \
  add --shelf KoboMelissa --username melissa
```

The user and shelf must already exist. The command fails without changing the library if either name is wrong.

### Create a shelf in Calibre-Web

Calibre-Web-Helper does not create shelves. In Calibre-Web, create a shelf named `KoboMelissa` and assign it to `melissa`. Enable Kobo sync if you want the shelf to appear on that user's Kobo. You can then verify the shelf from the command line:

```sh
calibre-web-helper \
  --appdb-file config/app.db \
  list-shelves
```

## Adding books safely

Before an add, the helper finds the exact username and verifies that the user owns the named shelf. The user and shelf must already exist. For a NextGen shelf owner using My Library, the book must also belong to that user's personal library. Import a new book without a shelf, then add it to the user's My Library through NextGen before assigning it to a shelf.

NextGen handles Kobo pagination per device, including batches larger than 100 books and books previously synced to the account. With `--legacy`, EPUB imports to Kobo-enabled shelves count distinct unsynced books, planned first-time memberships, and active reservations. They reject an add if the total would exceed 100 or the book was already synced and would be assigned to a new Kobo shelf. An existing shelf membership keeps its original timestamp in both modes.

Directory imports run in sorted order. An empty directory is an error unless you pass `--allow-empty`. The helper reports each invalid file but continues with valid files. Any failure makes the command exit nonzero. `--dry-run` validates the input but changes no database or library file and creates no helper lock.

A mutating EPUB import takes `<app.db>.calibre-web-helper.lock`. Without an app database, it takes `<metadata.db>.calibre-web-helper.lock` instead. The helper keeps and reuses this small lock file.

Before publishing files, the helper writes a recovery record to `<app.db>.calibre-web-helper-state.sqlite3`. The record includes database facts, the paths and hashes for staged, final, and backup files, and any applicable legacy Kobo capacity reservation.

After an interruption, the next mutating `add` reads that record and applies the compatibility mode of the new command. Use the mode appropriate for the current app database. Recovery resumes when the hashes and database state prove one safe outcome. If the evidence is inconclusive, the helper marks the operation `recovery_blocked` and stops for operator review. The two databases commit separately. Keep normal library backups.

When NextGen cleanup removes an empty shelf, the helper removes its OPDS exposure and records the shelf deletion for Kobo. Book deletion and database cleanup preserve known Kobo book UUIDs in deletion records so devices can process the removal on a later sync. If a synced book's UUID is unavailable, the helper keeps its ledger entry.

## License

Calibre-Web-Helper uses the BSD 2-Clause License. See [LICENSE](LICENSE).
