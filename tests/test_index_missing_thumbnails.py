import ast
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

class IndexThumbnailTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.video=Path(self.tmp.name)/'scene.mp4';self.video.write_bytes(b'video')
        self.generate=Mock(side_effect=lambda video,path,time:(path.write_bytes(b'jpeg') or True))
        self.ns={'Path':Path,'os':os,'emit':Mock(),'_generate_queue_thumb_unlocked':self.generate,'_ensure_library_filed_permissions':Mock()}
        for node in ast.parse(Path('main.py').read_text()).body:
            if isinstance(node,ast.FunctionDef) and node.name in ('_library_video_has_image','_library_export_missing_thumb'):
                exec(compile(ast.Module(body=[node],type_ignores=[]),'main.py','exec'),self.ns)
    def test_exports_once_and_preserves_art(self):
        self.assertTrue(self.ns['_library_export_missing_thumb'](self.video))
        self.assertEqual(self.video.with_name('scene-thumb.jpg').read_bytes(),b'jpeg')
        self.assertFalse(self.ns['_library_export_missing_thumb'](self.video))
        self.generate.assert_called_once()
    def test_existing_poster_is_preserved(self):
        self.video.with_name('scene-poster.webp').write_bytes(b'art')
        self.assertFalse(self.ns['_library_export_missing_thumb'](self.video))
        self.generate.assert_not_called()
    def test_failed_extraction_leaves_no_sidecar(self):
        self.generate.side_effect=None;self.generate.return_value=False
        self.assertFalse(self.ns['_library_export_missing_thumb'](self.video))
        self.assertFalse(self.video.with_name('scene-thumb.jpg').exists())
        self.assertEqual(list(self.video.parent.glob('.thumb-*')),[])
