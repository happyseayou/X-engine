// Keep the original, lossless values for copy. Only populate expanded groups,
// even if the receiver supplies several thousand bins or context records.
const labels = {
  backend: '接收节点', network: '网络接口', boards: '板卡', inputs: '输入映射',
  valid_data: '数据有效', state: '状态', running: '运行中', available: '可用',
  receive_integrity: '接收完整性', display: '显示链路', model_status: '模型状态',
  valid_runs: '有效区段', contexts: '补偿模型', output_scales: '输出缩放', block: '频块',
  segment_id: '分段 ID', revision_id: '修订 ID', correction_flags: '补偿标志',
  board_id: '板卡编号', board_input: 'ADC 输入', node_id: '节点', observation_id: '观测 ID',
  receiver_session_id: '接收会话', source_session_id: '源会话', source_epoch: '源 epoch',
  owner_generation: '控制代次', raw_bins: '原始频点', sample_rate_hz: '采样率 / Hz',
  center_hz: '中心频率 / Hz', cache: '缓存', result: '读数', ams: '板载监测',
  age_ms: '年龄 / ms', temperature_c: '温度 / °C', watchdog_healthy: '看门狗健康',
  watchdog_updated_at_unix_ms: '看门狗更新时间 / Unix ms', flags: '标志', quality: '质量',
  anomalies: '异常包隔离', by_reason: '按原因统计', last_warning: '最近告警',
  kernel_drops: '内核丢弃', user_ring_drops: '用户环丢弃', packets: '接收包数',
  source: '计数来源', scope: '统计范围', rx_bytes_phy: '物理口接收字节', rx_packets_phy: '物理口接收包数',
  rx_discards_phy: '物理口累计丢弃', rx_crc_errors_phy: '累计 CRC 错误', rx_out_of_buffer: '累计无缓冲',
  rx_packets: '接收包数', rx_bytes: '接收字节', rx_errors: '接收错误',
  rx_dropped: '接收丢弃', rx_missed_errors: '漏收', tx_packets: '发送包数',
  tx_bytes: '发送字节', latest_sample0: '最新 sample0', approved: '已批准', loaded: '已加载',
  actual: '实收模型', valid_until_sample0: '有效至 sample0', transport_failures: '传输失败',
  start_sample0: '起点 sample0', end_sample0: '终点 sample0', owned_blocks: '分配频块',
  observation_geometry: '观测几何', data_origin: '数据来源', error: '错误', reason: '原因'
};

function element(tag, text, cls) {
  const el = document.createElement(tag);
  if (cls) el.className = cls;
  if (text != null) el.textContent = text;
  return el;
}

const object = v => v !== null && typeof v === 'object';
const values = new WeakMap();
const PAGE = 24;

export function copyValue(container) {
  return values.has(container) ? JSON.stringify(values.get(container), null, 2) : null;
}

function field(key, value) {
  const row = element('div', null, 'diag-field');
  const name = element('span', labels[key] || key.replaceAll('_', ' '));
  name.title = key;
  const v = element('b', value === true ? '是' : value === false ? '否' : value ?? '—');
  if (/^(rx_dropped|rx_errors|rx_missed_errors|kernel_drops|user_ring_drops)$/.test(key) && Number(value) > 0 ||
      key === 'watchdog_healthy' && value === false) v.className = 'bad';
  row.append(name, v);
  return row;
}

function populate(parent, data, depth = 0) {
  const array = Array.isArray(data);
  const keys = array ? null : Object.keys(data);
  const size = array ? data.length : keys.length;
  const limit = Math.min(parent.limit || PAGE, size);
  const previous = new Map([...parent.children].filter(el => el.tagName === 'DETAILS').map(el => [el.dataset.key, el]));
  const rows = [];
  for (let i = 0; i < limit; i++) {
    const key = array ? String(i) : keys[i];
    const item = data[key];
    if (!object(item)) {
      rows.push(field(key, item));
      continue;
    }
    const name = array ? item.board_id != null ? '板卡 B' + item.board_id :
      item.block != null ? '频块 ' + item.block : '条目 ' + (i + 1) : labels[key] || key.replaceAll('_', ' ');
    const count = Array.isArray(item) ? item.length : Object.keys(item).length;
    const group = previous.get(key) || element('details', null, 'diag-group');
    if (!group.firstChild) {
      group.dataset.key = key;
      group.append(element('summary'), element('div', null, 'diag-body'));
      group.ontoggle = () => {
        if (group.open) populate(group.lastChild, group.payload, depth + 1);
      };
      group.open = depth === 0 && (size === 1 || key === 'backend' || array && i === 0);
    }
    group.payload = item;
    group.firstChild.title = key;
    group.firstChild.textContent = name + '  ·  ' + count + ' 项';
    if (group.open) populate(group.lastChild, item, depth + 1);
    rows.push(group);
  }
  if (limit < size) {
    const more = element('button', '再显示 ' + Math.min(PAGE, size - limit) + ' 项 · 共 ' + size + ' 项', 'ghost');
    more.onclick = () => { parent.limit = limit + PAGE; populate(parent, data, depth); };
    rows.push(more);
  }
  if (!size) rows.push(element('span', '暂无数据', 'muted'));
  // Retain open disclosures and keyboard focus across live status updates.
  rows.forEach((row, i) => {
    const current = parent.childNodes[i];
    if (current === row || current?.isEqualNode(row) && row.className === 'diag-field') return;
    if (current) current.replaceWith(row);
    else parent.append(row);
  });
  while (parent.childNodes.length > rows.length) parent.lastChild.remove();
}

export function diagnostics(container, data, empty = '等待数据') {
  if (!object(data)) {
    values.delete(container);
    container.textContent = empty;
    return;
  }
  values.set(container, data);
  populate(container, data);
}

export function writerStatus(container, context, labels) {
  const { recording } = context;
  const head = element('div', null, 'writer-header');
  head.append(element('strong', recording.format || '—'), element('span', recording.recording_id),
    element('span', (recording.duration_seconds ?? '—') + ' 秒'));
  const items = [head];
  for (const [node, value] of Object.entries(recording.node_results || {})) {
    const row = element('div', null, 'writer-node');
    const state = value.state === 'RECORDING' && String(value.rows_written ?? '0') === '0' ? 'SCHEDULED' : value.state;
    row.append(element('strong', node), element('span', '进程 ' + (context.processes?.[node]?.state || '未确认')),
      element('b', labels[state] || state || '待确认', ['INCOMPLETE', 'RECONCILE_REQUIRED'].includes(state) ? 'bad' : ''),
      element('span', '已写 ' + (value.rows_written ?? '—')), element('span', '已收 ' + (value.rows_received ?? '—')),
      element('span', '完整性 ' + (value.recording_integrity || '待确认')));
    for (const file of value.files || []) row.append(element('code', (file.format || '文件') + '  ' + file.path));
    items.push(row);
  }
  if (items.length === 1) items.push(element('span', '录制准备中，等待写入器回报'));
  container.replaceChildren(...items);
}
