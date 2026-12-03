use crate::{Compatibility, utils::now_utc_micro};
use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};

/// Remove an empty shelf and the records NextGen needs to process its deletion.
/// Callers hold an app database transaction across this operation.
pub(crate) fn remove_empty_shelf(
    conn: &Connection,
    shelf_id: i64,
    mode: Compatibility,
) -> Result<usize> {
    if mode == Compatibility::NextGen {
        let empty = conn.query_row(
            "SELECT NOT EXISTS (SELECT 1 FROM book_shelf_link WHERE shelf = ?1)",
            [shelf_id],
            |row| row.get::<_, bool>(0),
        )?;
        if !empty {
            return Ok(0);
        }

        conn.execute(
            "DELETE FROM opds_shelf_exposure WHERE shelf_id = ?1",
            [shelf_id],
        )
        .with_context(|| format!("Failed to remove NextGen OPDS exposure for shelf {shelf_id}"))?;
        conn.execute(
            "INSERT INTO shelf_archive (uuid, user_id, last_modified)
             SELECT uuid, user_id, ?2 FROM shelf
             WHERE id = ?1 AND uuid IS NOT NULL AND uuid <> '' AND user_id IS NOT NULL",
            params![shelf_id, now_utc_micro()],
        )
        .with_context(|| format!("Failed to archive NextGen shelf {shelf_id}"))?;
    }

    conn.execute(
        "DELETE FROM shelf WHERE id = ?1
         AND NOT EXISTS (SELECT 1 FROM book_shelf_link WHERE shelf = ?1)",
        [shelf_id],
    )
    .with_context(|| format!("Failed to remove empty shelf {shelf_id}"))
}

/// Save the identity Kobo received before removing this book from the sync ledger.
pub(crate) fn retire_kobo_sync(
    conn: &Connection,
    book_id: i64,
    metadata_uuid: Option<&str>,
) -> Result<usize> {
    conn.execute(
        "INSERT INTO kobo_deleted_book (user_id, book_uuid, deleted_at)
         SELECT user_id, COALESCE(NULLIF(book_uuid, ''), NULLIF(?2, '')), ?3
         FROM kobo_synced_books
         WHERE book_id = ?1 AND user_id IS NOT NULL
           AND COALESCE(NULLIF(book_uuid, ''), NULLIF(?2, '')) IS NOT NULL
         ON CONFLICT (user_id, book_uuid) DO NOTHING",
        params![book_id, metadata_uuid, now_utc_micro()],
    )
    .with_context(|| format!("Failed to record NextGen Kobo deletion for book {book_id}"))?;

    conn.execute(
        "DELETE FROM kobo_synced_books
         WHERE book_id = ?1 AND EXISTS (
             SELECT 1 FROM kobo_deleted_book
             WHERE user_id = kobo_synced_books.user_id
               AND book_uuid = COALESCE(NULLIF(kobo_synced_books.book_uuid, ''), NULLIF(?2, ''))
         )",
        params![book_id, metadata_uuid],
    )
    .with_context(|| format!("Failed to retire NextGen Kobo sync rows for book {book_id}"))
}

pub(crate) fn remove_book_from_shelves(
    conn: &Connection,
    book_id: i64,
    mode: Compatibility,
) -> Result<()> {
    let shelf_ids = conn
        .prepare("SELECT DISTINCT shelf FROM book_shelf_link WHERE book_id = ?1")?
        .query_map([book_id], |row| row.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    conn.execute("DELETE FROM book_shelf_link WHERE book_id = ?1", [book_id])?;
    println!(" -> Removed book from all Calibre-Web shelves.");

    for shelf_id in shelf_ids {
        let shelf_name: Option<String> = conn
            .query_row("SELECT name FROM shelf WHERE id = ?1", [shelf_id], |row| {
                row.get(0)
            })
            .optional()?;
        if remove_empty_shelf(conn, shelf_id, mode)? != 0
            && let Some(name) = shelf_name
        {
            println!(" -> Removed empty shelf '{name}'.");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, path::PathBuf};

    fn appdb_fixture() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE user (id INTEGER PRIMARY KEY);
             CREATE TABLE shelf (id INTEGER PRIMARY KEY, uuid TEXT, name TEXT,
                 user_id INTEGER REFERENCES user(id), created DATETIME, last_modified DATETIME);
             CREATE TABLE shelf_archive (id INTEGER PRIMARY KEY, uuid TEXT,
                 user_id INTEGER REFERENCES user(id), last_modified DATETIME);
             CREATE TABLE book_shelf_link (id INTEGER PRIMARY KEY, book_id INTEGER,
                 shelf INTEGER REFERENCES shelf(id), date_added DATETIME);
             CREATE TABLE opds_shelf_exposure (id INTEGER PRIMARY KEY,
                 user_id INTEGER NOT NULL REFERENCES user(id),
                 shelf_id INTEGER NOT NULL REFERENCES shelf(id), UNIQUE(user_id, shelf_id));
             CREATE TABLE kobo_synced_books (id INTEGER PRIMARY KEY,
                 user_id INTEGER REFERENCES user(id), book_id INTEGER, book_uuid TEXT);
             CREATE TABLE kobo_deleted_book (id INTEGER PRIMARY KEY,
                 user_id INTEGER NOT NULL REFERENCES user(id), book_uuid TEXT NOT NULL,
                 deleted_at DATETIME, UNIQUE(user_id, book_uuid));
             CREATE TABLE downloads (book_id INTEGER);
             CREATE TABLE archived_book (book_id INTEGER);
             CREATE TABLE kobo_reading_state (id INTEGER PRIMARY KEY, book_id INTEGER);
             CREATE TABLE kobo_bookmark (kobo_reading_state_id INTEGER REFERENCES kobo_reading_state(id));
             CREATE TABLE kobo_statistics (kobo_reading_state_id INTEGER REFERENCES kobo_reading_state(id));
             INSERT INTO user VALUES (1), (2);
             INSERT INTO shelf (id, uuid, name, user_id) VALUES
                 (1, 'shelf-uuid-a', 'Shelf A', 1),
                 (2, 'shelf-uuid-b', 'Shelf B', 2),
                 (3, 'shelf-uuid-c', 'Shelf C', 1);
             INSERT INTO book_shelf_link (shelf, book_id) VALUES (1, 7), (2, 7), (2, 8);
             INSERT INTO opds_shelf_exposure (user_id, shelf_id) VALUES (1, 1), (2, 2), (1, 3);
             INSERT INTO kobo_synced_books (user_id, book_id, book_uuid) VALUES
                 (1, 7, 'delivered-uuid'), (2, 7, NULL), (2, 8, 'kept-uuid'),
                 (1, 9, 'removed-earlier-uuid');",
        )
        .unwrap();
        conn
    }

    struct Library(PathBuf);

    impl Library {
        fn fixture() -> (Self, Connection) {
            let library = Self(std::env::temp_dir().join(format!(
                "calibre-web-helper-deletion-{}",
                uuid::Uuid::new_v4()
            )));
            fs::create_dir(&library.0).unwrap();
            let conn = Connection::open(library.0.join("metadata.db")).unwrap();
            conn.execute_batch(
                "CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT, path TEXT, uuid TEXT,
                     author_sort TEXT, has_cover INTEGER);
                 CREATE TABLE authors (id INTEGER PRIMARY KEY);
                 CREATE TABLE publishers (id INTEGER PRIMARY KEY);
                 CREATE TABLE series (id INTEGER PRIMARY KEY);
                 CREATE TABLE tags (id INTEGER PRIMARY KEY);
                 CREATE TABLE books_authors_link (book INTEGER, author INTEGER);
                 CREATE TABLE books_languages_link (book INTEGER);
                 CREATE TABLE books_publishers_link (book INTEGER, publisher INTEGER);
                 CREATE TABLE books_ratings_link (book INTEGER);
                 CREATE TABLE books_series_link (book INTEGER, series INTEGER);
                 CREATE TABLE books_tags_link (book INTEGER, tag INTEGER);
                 CREATE TABLE comments (book INTEGER);
                 CREATE TABLE data (id INTEGER PRIMARY KEY, book INTEGER, name TEXT, format TEXT);
                 CREATE TABLE identifiers (book INTEGER);
                 CREATE TABLE metadata_dirtied (book INTEGER);
                 CREATE TABLE annotations_dirtied (book INTEGER);
                 INSERT INTO books VALUES (7, 'Book 7', 'Author/Book 7', 'metadata-uuid', 'Author', 0),
                     (8, 'Book 8', 'Author/Book 8', 'kept-uuid', 'Author', 0);
                 INSERT INTO data (book, name, format) VALUES (8, 'Book 8 - Author', 'EPUB');",
            )
            .unwrap();
            fs::create_dir_all(library.0.join("Author/Book 8")).unwrap();
            fs::write(
                library.0.join("Author/Book 8/Book 8 - Author.epub"),
                b"book8",
            )
            .unwrap();
            (library, conn)
        }
    }

    impl Drop for Library {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn ids(conn: &Connection, query: &str) -> Vec<i64> {
        conn.prepare(query)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn archive(conn: &Connection, table: &str, uuid_column: &str) -> Vec<(i64, String, String)> {
        let timestamp_column = if table == "kobo_deleted_book" {
            "deleted_at"
        } else {
            "last_modified"
        };
        conn.prepare(&format!(
            "SELECT user_id, {uuid_column}, {timestamp_column} FROM {table} ORDER BY user_id, {uuid_column}"
        ))
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    #[test]
    fn nextgen_delete_archives_only_the_newly_empty_shelf_and_records_delivered_uuids() {
        let (library, mut metadata) = Library::fixture();
        let mut appdb = appdb_fixture();
        appdb
            .execute(
                "INSERT INTO kobo_deleted_book (user_id, book_uuid, deleted_at)
             VALUES (1, 'delivered-uuid', '2026-01-01 00:00:00.000000')",
                [],
            )
            .unwrap();

        crate::calibre::delete_book(
            &mut metadata,
            Some(&mut appdb),
            &library.0.join("metadata.db"),
            7,
            Compatibility::NextGen,
        )
        .unwrap();

        assert_eq!(ids(&metadata, "SELECT id FROM books"), [8]);
        assert_eq!(ids(&appdb, "SELECT id FROM shelf ORDER BY id"), [2, 3]);
        assert_eq!(
            ids(
                &appdb,
                "SELECT shelf_id FROM opds_shelf_exposure ORDER BY shelf_id"
            ),
            [2, 3]
        );
        let shelves = archive(&appdb, "shelf_archive", "uuid");
        assert!(
            matches!(&shelves[..], [(1, uuid, time)] if uuid == "shelf-uuid-a" && !time.is_empty())
        );
        let deletions = archive(&appdb, "kobo_deleted_book", "book_uuid");
        assert_eq!(deletions.len(), 2);
        assert_eq!(
            deletions[0],
            (
                1,
                "delivered-uuid".into(),
                "2026-01-01 00:00:00.000000".into()
            )
        );
        assert_eq!(deletions[1].0, 2);
        assert_eq!(deletions[1].1, "metadata-uuid");
        assert_eq!(
            ids(
                &appdb,
                "SELECT book_id FROM kobo_synced_books ORDER BY book_id"
            ),
            [8, 9]
        );
    }

    #[test]
    fn nextgen_clean_db_uses_metadata_and_retained_uuids_and_can_repeat() {
        let (library, mut metadata) = Library::fixture();
        let mut appdb = appdb_fixture();
        appdb
            .execute(
                "INSERT INTO kobo_synced_books (user_id, book_id) VALUES (2, 10)",
                [],
            )
            .unwrap();
        let clean = |metadata: &mut Connection, appdb: &mut Connection| {
            crate::cleanup::cleanup_databases(
                metadata,
                Some(appdb),
                &library.0,
                Compatibility::NextGen,
            )
            .unwrap();
        };

        clean(&mut metadata, &mut appdb);
        assert_eq!(ids(&metadata, "SELECT id FROM books"), [8]);
        assert_eq!(ids(&appdb, "SELECT id FROM shelf"), [2]);
        assert_eq!(ids(&appdb, "SELECT shelf_id FROM opds_shelf_exposure"), [2]);
        assert_eq!(
            ids(
                &appdb,
                "SELECT book_id FROM kobo_synced_books ORDER BY book_id"
            ),
            [8, 10]
        );
        let shelves = archive(&appdb, "shelf_archive", "uuid");
        assert_eq!(
            shelves.iter().map(|row| row.1.as_str()).collect::<Vec<_>>(),
            ["shelf-uuid-a", "shelf-uuid-c"]
        );
        let deletions = archive(&appdb, "kobo_deleted_book", "book_uuid");
        assert_eq!(
            deletions
                .iter()
                .map(|row| (row.0, row.1.as_str()))
                .collect::<Vec<_>>(),
            [
                (1, "delivered-uuid"),
                (1, "removed-earlier-uuid"),
                (2, "metadata-uuid")
            ]
        );

        clean(&mut metadata, &mut appdb);
        assert_eq!(archive(&appdb, "shelf_archive", "uuid"), shelves);
        assert_eq!(archive(&appdb, "kobo_deleted_book", "book_uuid"), deletions);
        assert_eq!(
            ids(
                &appdb,
                "SELECT book_id FROM kobo_synced_books ORDER BY book_id"
            ),
            [8, 10]
        );
    }

    #[test]
    fn nextgen_clean_shelves_removes_opds_exposure_and_archives_the_shelf() {
        let (_library, metadata) = Library::fixture();
        let mut appdb = appdb_fixture();

        crate::appdb::clean_empty_shelves(&mut appdb, &metadata, Compatibility::NextGen).unwrap();

        assert_eq!(ids(&appdb, "SELECT id FROM shelf ORDER BY id"), [1, 2]);
        assert_eq!(
            ids(
                &appdb,
                "SELECT shelf_id FROM opds_shelf_exposure ORDER BY shelf_id"
            ),
            [1, 2]
        );
        let shelves = archive(&appdb, "shelf_archive", "uuid");
        assert!(
            matches!(&shelves[..], [(1, uuid, time)] if uuid == "shelf-uuid-c" && !time.is_empty())
        );
    }

    #[test]
    fn nextgen_delete_and_clean_db_roll_back_on_opds_sql_error() {
        for cleanup in [false, true] {
            let (library, mut metadata) = Library::fixture();
            let mut appdb = appdb_fixture();
            appdb
                .execute_batch(
                    "CREATE TRIGGER deny_opds_delete BEFORE DELETE ON opds_shelf_exposure
                 BEGIN SELECT RAISE(ABORT, 'OPDS test failure'); END;",
                )
                .unwrap();

            let result = if cleanup {
                crate::cleanup::cleanup_databases(
                    &mut metadata,
                    Some(&mut appdb),
                    &library.0,
                    Compatibility::NextGen,
                )
            } else {
                crate::calibre::delete_book(
                    &mut metadata,
                    Some(&mut appdb),
                    &library.0.join("metadata.db"),
                    7,
                    Compatibility::NextGen,
                )
            };

            assert!(format!("{:#}", result.unwrap_err()).contains("OPDS test failure"));
            assert_eq!(ids(&metadata, "SELECT id FROM books ORDER BY id"), [7, 8]);
            assert_eq!(ids(&appdb, "SELECT id FROM shelf ORDER BY id"), [1, 2, 3]);
            assert_eq!(
                ids(
                    &appdb,
                    "SELECT book_id FROM book_shelf_link ORDER BY book_id"
                ),
                [7, 7, 8]
            );
            assert_eq!(
                ids(
                    &appdb,
                    "SELECT book_id FROM kobo_synced_books ORDER BY book_id"
                ),
                [7, 7, 8, 9]
            );
            assert!(archive(&appdb, "shelf_archive", "uuid").is_empty());
            assert!(archive(&appdb, "kobo_deleted_book", "book_uuid").is_empty());
        }
    }

    #[test]
    fn legacy_cleanup_works_without_nextgen_tables_or_columns() {
        let (library, mut metadata) = Library::fixture();
        let mut appdb = appdb_fixture();
        appdb
            .execute_batch(
                "DROP TABLE opds_shelf_exposure;
             DROP TABLE kobo_deleted_book;
             ALTER TABLE kobo_synced_books DROP COLUMN book_uuid;",
            )
            .unwrap();

        crate::cleanup::cleanup_databases(
            &mut metadata,
            Some(&mut appdb),
            &library.0,
            Compatibility::Legacy,
        )
        .unwrap();

        assert_eq!(ids(&metadata, "SELECT id FROM books"), [8]);
        assert_eq!(ids(&appdb, "SELECT id FROM shelf"), [2]);
        assert_eq!(ids(&appdb, "SELECT book_id FROM kobo_synced_books"), [8]);
        assert!(archive(&appdb, "shelf_archive", "uuid").is_empty());
    }

    #[test]
    fn nextgen_reserves_the_app_commit_lock_before_deleting_metadata() {
        for cleanup in [false, true] {
            let (library, mut metadata) = Library::fixture();
            let path = library.0.join("app.db");
            appdb_fixture()
                .backup(rusqlite::MAIN_DB, &path, rusqlite::backup::NO_PROGRESS)
                .unwrap();
            let mut appdb = Connection::open(&path).unwrap();
            appdb.pragma_update(None, "journal_mode", "DELETE").unwrap();
            appdb.busy_timeout(std::time::Duration::ZERO).unwrap();
            let reader = Connection::open(&path).unwrap();
            reader.execute_batch("BEGIN").unwrap();
            assert_eq!(ids(&reader, "SELECT id FROM shelf ORDER BY id"), [1, 2, 3]);
            let run = |metadata: &mut Connection, appdb: &mut Connection| {
                if cleanup {
                    crate::cleanup::cleanup_databases(
                        metadata,
                        Some(appdb),
                        &library.0,
                        Compatibility::NextGen,
                    )
                } else {
                    crate::calibre::delete_book(
                        metadata,
                        Some(appdb),
                        &library.0.join("metadata.db"),
                        7,
                        Compatibility::NextGen,
                    )
                }
            };
            let error = run(&mut metadata, &mut appdb).unwrap_err();
            assert!(format!("{error:#}").contains("database is locked"));
            reader.execute_batch("COMMIT").unwrap();
            assert_eq!(ids(&metadata, "SELECT id FROM books ORDER BY id"), [7, 8]);
            assert!(archive(&appdb, "kobo_deleted_book", "book_uuid").is_empty());
            // The retry still has the metadata UUID needed for the old ledger row.
            run(&mut metadata, &mut appdb).unwrap();
            assert!(
                archive(&appdb, "kobo_deleted_book", "book_uuid")
                    .iter()
                    .any(|(user, uuid, _)| *user == 2 && uuid == "metadata-uuid")
            );
        }
    }
}
