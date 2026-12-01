#!/usr/bin/env python3
"""Read-only proof that legacy operations remain queryable after migration."""
import argparse,hashlib,json,pathlib,urllib.request

def verify_legacy(root, legacy):
    state=json.loads((root/'managed-state.json').read_text())
    for identity,expected in legacy['operations'].items():
        actual=state['operations'].get(identity)
        if actual is None:
            key=hashlib.sha256(identity.encode()).hexdigest()
            receipt=json.loads((root/'managed-operations'/f'{key}.json').read_text())
            assert receipt['schema']=='xengine.managed_operation.v1'
            assert receipt['operation_id']==identity
            actual=receipt['operation']
        assert actual==expected,identity
    assert len(state['operations'])<=128
    assert not any(op['state']=='pending' for op in state['operations'].values())
    assert state['archived_operation_count']+len(state['operations'])>=len(legacy['operations'])
    return state

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--legacy',type=pathlib.Path,required=True)
    p.add_argument('--root',type=pathlib.Path,default=pathlib.Path('/var/lib/xengine'))
    p.add_argument('--url',default='http://127.0.0.1:50053')
    p.add_argument('--output',type=pathlib.Path,required=True)
    a=p.parse_args();legacy=json.loads(a.legacy.read_text());assert len(legacy['operations'])>=4096
    state=verify_legacy(a.root,legacy)
    def get(path):
        with urllib.request.urlopen(a.url.rstrip('/')+path,timeout=10) as r:return json.load(r)
    status=get('/api/status');assert status['state']=='idle' and not status['running']
    assert not status.get('recording',{}).get('writer_active',False)
    public=status['managed'];assert public['operation_storage']=='immutable_disk_receipts'
    assert public['operation_hot_count']==len(state['operations'])
    assert public['operation_count']==public['operation_hot_count']+public['operation_archived_count']
    ids=list(legacy['operations']);samples=[ids[0],ids[len(ids)//2],ids[-1]]
    for identity in samples:
        actual=get('/api/managed/operations/'+identity)
        assert actual['operation_id']==identity and actual['operation']==legacy['operations'][identity]
    value={'status':'PASS','scope':'read-only legacy receipt migration and HTTP lookup',
           'legacy_operations_verified':len(ids),'operation_count':public['operation_count'],
           'operation_hot_count':public['operation_hot_count'],'operation_archived_count':public['operation_archived_count'],
           'http_lookup_ids':samples,'legacy_sha256':hashlib.sha256(a.legacy.read_bytes()).hexdigest(),
           'hardware_writes':False}
    a.output.parent.mkdir(parents=True,exist_ok=True);a.output.write_text(json.dumps(value,indent=2)+'\n')
    print(json.dumps(value))
if __name__=='__main__':main()
