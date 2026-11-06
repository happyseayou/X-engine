#!/usr/bin/env bash
set -Eeuo pipefail

LOG_DIR="$1"
SPECTRA_LIMIT="$2"
FULL_ACCEPTANCE="${3:-false}"
EXPECTED="$((SPECTRA_LIMIT * 32))"

metric() {
  local file=$1 name=$2
  awk -v name="${name}" '$1==name {printf "%.0f",$2; found=1} END{if(!found)exit 1}' "${file}"
}

for rank in spark-1 spark-2; do
  file="${LOG_DIR}/${rank}.metrics"
  accepted="$(metric "${file}" xengine_packets_accepted_total)"
  [[ "${accepted}" == "${EXPECTED}" ]] || {
    echo "${rank}: accepted=${accepted}, expected=${EXPECTED}" >&2; exit 1;
  }
  for counter in \
    xengine_packets_invalid_total \
    xengine_sequence_gaps_total \
    xengine_gpu_errors_total \
    xengine_writer_errors_total \
    xengine_packet_mmap_drops \
    xengine_packet_mmap_freeze_queue; do
    value="$(metric "${file}" "${counter}")"
    [[ "${value}" == 0 ]] || { echo "${rank}: ${counter}=${value}" >&2; exit 1; }
  done
  depth="$(metric "${file}" xengine_assembly_queue_depth)"
  [[ "${depth}" == 0 ]] || { echo "${rank}: final queue depth=${depth}" >&2; exit 1; }
done

if [[ "${FULL_ACCEPTANCE}" == true ]]; then
  observation_id="$(basename "${LOG_DIR}")"
  output_dir="/home/xieyangfan/xengine-data/stage3/${observation_id}"
  manifest_count="$(find "${output_dir}" -maxdepth 1 -name 'observation-*-window-*.manifest.json' -print | wc -l)"
  ((manifest_count >= 10)) || {
    echo "full acceptance produced ${manifest_count} manifests, expected at least 10" >&2
    exit 1
  }
  if find "${output_dir}" -maxdepth 1 -name 'observation-*-window-*.manifest.json' \
      -exec grep -l '"partial": true' {} + | grep -q .; then
    echo "full acceptance contains a partial manifest" >&2
    exit 1
  fi
fi
echo "Stage3 validation passed: expected packets per rank=${EXPECTED}"
