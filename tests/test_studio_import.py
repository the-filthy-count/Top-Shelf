import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from app.core import studio_import


class StudioImportTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.destination = self.root / 'New Studio'
        self.destination.mkdir()
        self.other = self.root / 'Performer'
        self.other.mkdir()
        self.conn = sqlite3.connect(':memory:')
        self.addCleanup(self.conn.close)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript("""
            CREATE TABLE library_files(destination TEXT UNIQUE, library_root TEXT, updated_at TEXT,
              current_filename TEXT, filename_stem TEXT, created_at TEXT, is_removed INTEGER DEFAULT 0);
            CREATE TABLE processed_files(id INTEGER PRIMARY KEY, destination TEXT, destination_base TEXT,
              status TEXT, match_studio TEXT, match_date TEXT);
        """)
        self.db = SimpleNamespace(get_conn=lambda: self.conn)
        self.names = {'new studio'}
        self.extensions = {'.mp4'}

    def episode(self, folder, name, studio):
        video = folder / (name + '.mp4')
        video.write_bytes(b'video')
        video.with_suffix('.nfo').write_text(
            f'<episodedetails><studio>{studio}</studio><aired>2024-02-01</aired></episodedetails>'
        )
        return video

    def move(self, video):
        return Path(studio_import.move_episode(
            self.db, str(video), [self.root], self.destination, str(self.root),
            self.names, self.extensions,
        ))

    def test_scan_uses_metadata_and_excludes_destination(self):
        matching = self.episode(self.other, 'Match', 'New Studio')
        self.episode(self.other, 'New Studio in the filename', 'Different Studio')
        self.episode(self.destination, 'Already moved', 'New Studio')
        indexed = self.other / 'Indexed.mp4'
        indexed.write_bytes(b'video')
        with self.conn:
            self.conn.execute("INSERT INTO processed_files VALUES(1, ?, '', 'filed', 'New Studio', '2023-01-01')",
                              (str(indexed),))
        result = studio_import.scan(self.db, [self.root], self.destination, self.names, self.extensions)
        self.assertEqual({row['path'] for row in result['files']}, {str(matching), str(indexed)})

    def test_move_updates_library_and_history_and_preserves_sidecars(self):
        video = self.episode(self.other, 'Match', 'New Studio')
        subtitle = video.with_suffix('.en.srt')
        subtitle.write_text('Subtitle')
        with self.conn:
            self.conn.execute("INSERT INTO library_files(destination) VALUES(?)", (str(video),))
            self.conn.execute("INSERT INTO processed_files VALUES(1, ?, '', 'filed', 'New Studio', '2024-02-01')",
                              (str(video),))
        moved = self.move(video)
        self.assertEqual(moved, self.destination / 'Season 2024' / video.name)
        self.assertEqual(moved.read_bytes(), b'video')
        self.assertTrue(moved.with_suffix('.nfo').is_file())
        self.assertEqual(moved.with_suffix('.en.srt').read_text(), 'Subtitle')
        self.assertFalse(video.exists())
        for table in ('library_files', 'processed_files'):
            self.assertEqual(self.conn.execute(f'SELECT destination FROM {table}').fetchone()[0], str(moved))

    def test_collision_keeps_both_files_in_place(self):
        video = self.episode(self.other, 'Match', 'New Studio')
        season = self.destination / 'Season 2024'
        season.mkdir()
        existing = season / video.name
        existing.write_bytes(b'existing')
        with self.assertRaisesRegex(ValueError, 'already exists'):
            self.move(video)
        self.assertTrue(video.is_file())
        self.assertTrue(video.with_suffix('.nfo').is_file())
        self.assertEqual(existing.read_bytes(), b'existing')

    def test_index_failure_restores_video_and_sidecars(self):
        video = self.episode(self.other, 'Match', 'New Studio')
        self.conn.execute("""CREATE TRIGGER fail_index BEFORE INSERT ON library_files
            BEGIN SELECT RAISE(ABORT, 'index unavailable'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'index unavailable'):
            self.move(video)
        self.assertEqual(video.read_bytes(), b'video')
        self.assertTrue(video.with_suffix('.nfo').is_file())
        self.assertFalse((self.destination / 'Season 2024' / video.name).exists())
