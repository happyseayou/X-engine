import importlib.util,json,pathlib,tempfile,unittest
from unittest.mock import patch
p=pathlib.Path(__file__).resolve().parents[1]/'scripts/cleanup_observations.py'
s=importlib.util.spec_from_file_location('cleanup',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m)

class CleanupTests(unittest.TestCase):
 def setup_case(self):
  d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);base=pathlib.Path(d.name);root=base/'measurements';root.mkdir();folder=root/'experiment-123';folder.mkdir()
  for n,v in [('data.h5',b'raw'),('points.csv',b'rows'),('settings.json',b'{"gain":1}'),('result.json',b'{"outcome":"PASS"}')]:
   (folder/n).write_bytes(v)
  return root,folder,base/'evidence'
 def test_cleanup_removes_only_reviewed_data_and_keeps_metadata_exactly(self):
  root,folder,evidence=self.setup_case();plan=m.create_plan(root,evidence);self.assertEqual(plan['files'],2)
  with patch.object(m,'idle'):result=m.apply_plan(evidence,'unused')
  self.assertEqual(result['files_removed'],2);self.assertEqual((folder/'settings.json').read_bytes(),b'{"gain":1}')
  self.assertEqual((folder/'result.json').read_bytes(),b'{"outcome":"PASS"}');self.assertFalse((folder/'data.h5').exists());self.assertFalse((folder/'points.csv').exists())
  self.assertFalse(json.loads((folder/'data-cleanup.json').read_text())['can_recompute_from_original_data'])
 def test_changed_file_blocks_the_entire_cleanup_before_any_deletion(self):
  root,folder,evidence=self.setup_case();m.create_plan(root,evidence);(folder/'points.csv').write_bytes(b'changed')
  with patch.object(m,'idle'),self.assertRaises(AssertionError):m.apply_plan(evidence,'unused')
  self.assertTrue((folder/'data.h5').exists());self.assertFalse((folder/'data-cleanup.json').exists())
 def test_symlink_in_experiment_is_never_followed(self):
  root,folder,evidence=self.setup_case();(folder/'outside.h5').symlink_to(folder/'settings.json')
  with self.assertRaises(AssertionError):m.create_plan(root,evidence)
 def test_active_receiver_prevents_all_deletion(self):
  root,folder,evidence=self.setup_case();m.create_plan(root,evidence)
  with patch.object(m,'idle',side_effect=AssertionError('receiver active')),self.assertRaises(AssertionError):m.apply_plan(evidence,'unused')
  self.assertTrue((folder/'data.h5').exists());self.assertFalse((folder/'data-cleanup.json').exists())

if __name__=='__main__':unittest.main()
