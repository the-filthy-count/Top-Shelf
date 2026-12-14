import unittest
from app.integrations.tpdb_images import scene_image
class ImageTests(unittest.TestCase):
    def test_object_posters_without_background(self):
        self.assertEqual(scene_image({'background':{},'posters':{'large':'poster.jpg'}}),'poster.jpg')
    def test_list_and_string_posters(self):
        for posters in (['poster.jpg'],[{'url':'poster.jpg'}],'poster.jpg'):
            self.assertEqual(scene_image({'posters':posters}),'poster.jpg')
    def test_background_preference_and_missing(self):
        self.assertEqual(scene_image({'background':{'medium':'wide.jpg'},'posters':{'large':'poster.jpg'}}),'wide.jpg')
        self.assertEqual(scene_image({'posters':[None,{},3]}),'')
