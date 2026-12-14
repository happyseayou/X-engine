#!/usr/bin/env bash
# Install a validated Spark node profile while Hub has released the receiver
# and all owned processors. Only the Agent's service is restarted here.
set -euo pipefail
profile=$(realpath "${1:?managed YAML required}")
dropin=$(realpath "${2:?Agent CPUAffinity drop-in required}")
expected=${3:?expected pre-change managed YAML sha256 required}
evidence=${4:?evidence directory required}
requested_batch=${5:-}
current=/opt/xengine/current
config=/etc/xengine/current-managed.yaml
target=/etc/systemd/system/processor-agent.service.d/placement.conf
mkdir -p "$evidence"
test ! -f "$evidence/placement.json"
test "$(systemctl is-active xengine.service)" = inactive
test "$(systemctl is-active t510-time-rx.service)" = inactive
test "$(systemctl show xengine.service -p MainPID --value)" = 0
test "$(systemctl is-active processor-agent.service)" = active
test "$(cat /sys/fs/cgroup/system.slice/processor-agent.service/cgroup.procs)" = "$(systemctl show processor-agent.service -p MainPID --value)"
if pgrep -x 'xengine|bgcal|mswriter' >/dev/null; then exit 1; fi
echo "$expected  $config" | sha256sum -c -
cmp "$config" "$current/configs/current-managed.yaml"
cp "$config" "$evidence/previous.yaml"
if test -f "$target"; then cp "$target" "$evidence/previous.conf"; fi
"$current/bin/xengine" --current-config "$profile" --validate-config > "$evidence/placement.json"
python3 - "$config" "$profile" "$dropin" "$evidence/placement.json" "$requested_batch" <<'PY'
import sys,json,yaml,pathlib,hashlib
old,new,dropin,report=[pathlib.Path(x) for x in sys.argv[1:5]]
before,after=[yaml.safe_load(x.read_text()) for x in (old,new)]
a=json.loads(report.read_text())['requested_affinity']
assert a['service_cpus']==after['service_cpus']
for k in ('service_cpus','writer_cpu','rx_workers_per_cpu','rx_cpus','gpu_cpu','prepare_cpu'):
    if k=='rx_workers_per_cpu': assert before.get(k,1)==after.get(k,1)
    before.pop(k,None); after.pop(k,None)
if sys.argv[5]:
    requested=int(sys.argv[5])
    assert 0 < requested <= 4096 and requested==after['gpu_batch']==json.loads(report.read_text())['gpu_batch']
    before.pop('gpu_batch');after.pop('gpu_batch')
assert before==after,'unrelated settings differ'
conf=dropin.read_text().splitlines()
assert 'CPUAffinity='+' '.join(map(str,a['service_cpus'])) in conf
assert 'Environment=MSWRITER_CPU='+str(json.loads(report.read_text())['writer_cpu']) in conf
p=pathlib.Path('/opt/xengine/current')
assert json.loads((p/'release.json').read_text())['files']['configs/current-managed.yaml']==hashlib.sha256(old.read_bytes()).hexdigest()
assert not json.loads(pathlib.Path('/var/lib/xengine/managed-v3-state.json').read_text())['active']
PY
sudo -n install -Dm644 "$dropin" "$target"
sudo -n systemctl daemon-reload
sudo -n python3 - "$profile" "$config" "$target" "$expected" <<'PY'
import sys,hashlib,json,pathlib,os,datetime
root=pathlib.Path('/opt/xengine/current')
src,cfg,agent=map(pathlib.Path,sys.argv[1:4])
manifest=root/'release.json'
release=json.loads(manifest.read_text())
key='configs/current-managed.yaml'
sha=lambda data:hashlib.sha256(data).hexdigest()
assert sha(cfg.read_bytes())==sha((root/key).read_bytes())==release['files'][key]==sys.argv[4]
def publish(p,content):
    t=p.with_name('.'+p.name+'.placement')
    with t.open('xb') as f:
        f.write(content);f.flush();os.fsync(f.fileno())
    t.chmod(0o644)
    t.replace(p)
data=src.read_bytes()
publish(cfg,data)
publish(root/key,data)
release['files'][key]=sha(data)
release['cpu_placement']={'applied_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
    'previous_config_sha256':sys.argv[4],'config_sha256':sha(data),'agent_dropin_sha256':sha(agent.read_bytes()),
    'science_qualification':'not_assessed'}
publish(manifest,(json.dumps(release,indent=2)+'\n').encode())
PY
cmp "$config" "$current/configs/current-managed.yaml"
sudo -n systemctl restart processor-agent.service
systemctl is-active processor-agent.service
sha256sum "$target" "$config" "$current/release.json" > "$evidence/placement.sha256"
