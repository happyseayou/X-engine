#!/usr/bin/env python3
"""Explicit operator cleanup of old scientific arrays, retaining all evidence metadata.

Create a reviewed manifest with --plan, then apply exactly that manifest. No
device writes, service restart, database deletion or control-ledger removal.
"""
import argparse,datetime,hashlib,json,os,pathlib,re,shutil,stat,urllib.request

def raw_file(name):
    return name in ('points.jsonl','points.csv') or name.endswith(('.h5','.hdf5'))

def idle(base):
    with urllib.request.urlopen(base.rstrip('/')+'/api/status',timeout=10) as r:s=json.load(r)
    assert s['state']=='idle' and not s['running'],'receiver must be idle'
    assert not s.get('recording',{}).get('writer_active',False),'writer still active'
    assert s.get('managed',{}).get('prepared') is False,'observation still prepared'
    return s

def safe_root(root):
    assert root.is_dir() and not root.is_symlink()
    assert root.absolute()==root.resolve(),'cleanup root must be canonical'

def create_plan(root,directory):
    safe_root(root);directory.mkdir(parents=True,exist_ok=False)
    rows=[];folders=[];retained={}
    for folder in sorted(root.iterdir()):
        assert not folder.is_symlink(),'symlink in measurement root'
        if not folder.is_dir():continue
        assert re.fullmatch(r'experiment-[0-9]+',folder.name),'unexpected experiment name'
        folders.append(folder.name)
        for f in sorted(folder.iterdir()):
            assert not f.is_symlink() and f.is_file(),'unexpected nested path'
            if raw_file(f.name):
                s=f.stat();rows.append({'path':str(f.relative_to(root)),'bytes':s.st_size,'inode':s.st_ino,'mtime_ns':s.st_mtime_ns})
            else:
                with f.open('rb') as stream:retained[str(f.relative_to(root))]=hashlib.file_digest(stream,'sha256').hexdigest()
    data=json.dumps(rows,separators=(',',':')).encode();(directory/'files.json').write_bytes(data)
    (directory/'retained-metadata-sha256.json').write_text(json.dumps(retained,indent=2)+'\n')
    summary={'state':'PLANNED','root':str(root),'experiments':folders,'files':len(rows),'bytes':sum(r['bytes'] for r in rows),
             'manifest_sha256':hashlib.sha256(data).hexdigest(),'created_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
             'retained':'settings, results, scientific reviews, events, SHA manifests, calibrations, control ledger and Hub database'}
    (directory/'plan.json').write_text(json.dumps(summary,indent=2)+'\n')
    return summary

def apply_plan(directory,base):
    p=json.loads((directory/'plan.json').read_text());root=pathlib.Path(p['root']);safe_root(root);idle(base)
    data=(directory/'files.json').read_bytes();assert hashlib.sha256(data).hexdigest()==p['manifest_sha256']
    rows=json.loads(data);assert len(rows)==p['files'] and sum(r['bytes'] for r in rows)==p['bytes']
    assert not (directory/'result.json').exists(),'cleanup already has a result'
    # Verify the complete set before any deletion. Never follow symlinks.
    for r in rows:
        rel=pathlib.PurePosixPath(r['path']);assert len(rel.parts)==2 and rel.parts[0] in p['experiments'] and raw_file(rel.name)
        f=root/rel;assert not f.parent.is_symlink() and not f.is_symlink();s=f.stat()
        assert stat.S_ISREG(s.st_mode) and (s.st_ino,s.st_size,s.st_mtime_ns)==(r['inode'],r['bytes'],r['mtime_ns']),r['path']
    before=shutil.disk_usage(root).free;now=datetime.datetime.now(datetime.timezone.utc).isoformat()
    marker={'schema':'xengine.science_data_cleanup.v1','state':'PURGE_IN_PROGRESS','started_at_utc':now,
            'manifest_sha256':p['manifest_sha256'],'original_data_available':False,'reason':'operator explicitly requested all previous raw observations removed, including the passed eight-hour run',
            'metadata_retained':True,'can_recompute_from_original_data':False}
    for folder in p['experiments']:
        path=root/folder/'data-cleanup.json';assert not path.exists(),'experiment already has a cleanup marker'
        path.write_text(json.dumps(marker,indent=2)+'\n')
        with path.open('rb') as f:os.fsync(f.fileno())
    removed=0
    with (directory/'removed.jsonl').open('x') as log:
        for n,r in enumerate(rows):
            if n%1000==0:idle(base)
            f=root/r['path'];s=f.lstat();assert stat.S_ISREG(s.st_mode) and (s.st_ino,s.st_size,s.st_mtime_ns)==(r['inode'],r['bytes'],r['mtime_ns'])
            f.unlink();removed+=r['bytes'];log.write(json.dumps(r)+'\n')
            if n%500==0:log.flush();os.fsync(log.fileno())
        log.flush();os.fsync(log.fileno())
    for folder in p['experiments']:
        path=root/folder/'data-cleanup.json';path.write_text(json.dumps(dict(marker,state='PURGED',finished_at_utc=datetime.datetime.now(datetime.timezone.utc).isoformat()),indent=2)+'\n')
        assert not any(raw_file(f.name) for f in path.parent.iterdir() if f.is_file())
    retained=json.loads((directory/'retained-metadata-sha256.json').read_text())
    for name,sha in retained.items():
        with (root/name).open('rb') as stream:assert hashlib.file_digest(stream,'sha256').hexdigest()==sha,name
    result={'status':'PASS','experiments':len(p['experiments']),'files_removed':len(rows),'bytes_removed':removed,
            'free_bytes_before':before,'free_bytes_after':shutil.disk_usage(root).free,'manifest_sha256':p['manifest_sha256'],
            'metadata_retained':True,'retained_metadata_files_verified':len(retained),'hardware_writes':False,'can_recompute_deleted_data':False}
    (directory/'result.json').write_text(json.dumps(result,indent=2)+'\n');return result

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=pathlib.Path,default=pathlib.Path('/var/lib/xengine/measurements'));p.add_argument('--directory',type=pathlib.Path,required=True);p.add_argument('--url',default='http://127.0.0.1:50053')
    m=p.add_mutually_exclusive_group(required=True);m.add_argument('--plan',action='store_true');m.add_argument('--apply',action='store_true');a=p.parse_args()
    idle(a.url);value=create_plan(a.root,a.directory) if a.plan else apply_plan(a.directory,a.url)
    print(json.dumps({k:v for k,v in value.items() if k!='experiments'}|({'experiment_count':len(value['experiments'])} if isinstance(value.get('experiments'),list) else {})))
if __name__=='__main__':main()
