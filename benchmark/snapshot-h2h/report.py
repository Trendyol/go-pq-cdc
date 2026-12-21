"""Render the measured snapshot/CDC/WAL timelines; standard library only."""
import argparse
import json
import math
from pathlib import Path
from xml.sax.saxutils import escape

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('results', type=Path)
parser.add_argument('--nolock', action='store_true', help='label the experimental LOW-lock bypass and prefix the SVG filename')
args = parser.parse_args()
root = args.results
modes = {'Online': '#17669a', 'Legacy': '#ae511e'}
data = {}
for name in modes:
    path = root / f'{name.lower()}.jsonl'
    try:
        data[name] = [json.loads(line) for line in path.read_text().splitlines()]
    except (OSError, ValueError) as exc:
        parser.error(f'{path}: {exc}')

events = {name: {r['event']: r for r in rs if r['event'] != 'sample'} for name, rs in data.items()}
samples = {name: [r for r in rs if r['event'] == 'sample'] for name, rs in data.items()}
complete = all('stream_finished' in es and (root / f'{n.lower()}.exit').read_text().strip() == '0'
               for n, es in events.items())
header = events['Online']['start']
writer = {}
for name in modes:
    path = root / f'{name.lower()}-writer.json'
    if path.is_file():
        try:
            writer[name] = json.loads(path.read_text())
        except (OSError, ValueError) as exc:
            parser.error(f'{path}: {exc}')
tombstones = {name: es['tombstone_seen'] for name, es in events.items() if 'tombstone_seen' in es}
base_height = 1390 if writer else 1160
has_resources = any('process_cpu_percent' in r for ss in samples.values() for r in ss)
resource_top = base_height + (475 if tombstones else 0)
width, height = 1150, resource_top + (460 if has_resources else 0)
for rows in samples.values():
    for row in rows:
        row['cdc_backlog'] = max(0, row['committed_updates'] - row['cdc_updates'])
left, right = 105, 1100
t_max = max(r['s'] for rs in data.values() for r in rs)
tick = 60 if t_max > 120 else 20
x_max = max(tick, math.ceil(t_max / tick) * tick)
parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img" aria-labelledby="title">',
         '<title id="title">Online vs legacy PostgreSQL snapshot benchmark</title>',
         '<rect width="100%" height="100%" fill="#f9fafb"/>']


def text(x, y, value, size=14, color='#334155', anchor='start', bold=False):
    parts.append(f'<text x="{x:.1f}" y="{y:.1f}" font-family="system-ui,sans-serif" font-size="{size}" '
                 f'fill="{color}" text-anchor="{anchor}" font-weight="{700 if bold else 400}">{escape(value)}</text>')


def line(x1, y1, x2, y2, stroke='#dae3ed', dash='', weight=1):
    parts.append(f'<path d="M{x1:.1f},{y1:.1f} L{x2:.1f},{y2:.1f}" stroke="{stroke}" '
                 f'stroke-width="{weight}" stroke-dasharray="{dash}"/>')


def x(s):
    return left + (right - left) * s / x_max


text(38, 49, 'Online vs. legacy snapshot + CDC', 33, '#0f172a', bold=True)
text(38, 81, f'PostgreSQL {header["postgres"]}  ·  {header["rows"]:,} rows each  ·  '
     f'chunk size {header["chunk_size"]:,}  ·  {header["target_updates_per_s"]:,} updates/s target per source', 16)
status = 'Elapsed time from connector start. Single paired run.' if complete else 'PARTIAL RUN — not a completed comparison.'
if args.nolock:
    status += ' Experimental: online LOW lock disabled; snapshot correctness is not guaranteed.'
text(38, 109, status, 15)
for i, n in enumerate(modes):
    y = 142 + 45 * i
    es = events[n]
    end = es.get('stream_finished', es.get('tombstone_seen', {}))
    labels = [f'{label} {es[k]["s"]:.2f}s' for k, label in
              [('first_cdc', 'first CDC'), ('snapshot_end', 'snapshot END'),
               ('tombstone_committed', 'tombstone commit'), ('tombstone_seen', 'tombstone ACK'),
               ('stream_finished', 'stream closed')] if k in es]
    text(38, y, n, 16, modes[n], bold=True)
    text(116, y, '   ·   '.join(labels), 14)
    if end and 'load_end' in es:
        count = es['load_end']['committed_updates']
        rate = count / (es['load_end']['s'] - es['load_start']['s'])
        drain = es['tombstone_seen']['s'] - es['tombstone_committed']['s']
        text(116, y + 18, f'{count:,} updates / {rate:,.0f} per s  ·  tombstone delay {max(0, drain):.3f}s', 13)


legacy_first = events['Legacy'].get('first_cdc', {})
legacy_last = events['Legacy'].get('tombstone_seen', {})
if 'cdc_updates' in legacy_first and 'cdc_updates' in legacy_last:
    elapsed = legacy_last['s'] - legacy_first['s']
    delivered = legacy_last['cdc_updates'] - legacy_first['cdc_updates']
    if elapsed > 0 and delivered >= 0:
        text(116, 223, f'Legacy CDC-only read rate: {delivered / elapsed:,.0f} updates/s '
             f'(first CDC to tombstone ACK; {elapsed:.2f}s, snapshot excluded)', 13, modes['Legacy'])


def panel(top, label, key, factor, unit, steps=4):
    bottom = top + 140
    values = [r[key] / factor for ss in samples.values() for r in ss if key in r]
    ceiling = max(values, default=1)
    grid = 10 ** math.floor(math.log10(max(1, ceiling) / steps))
    maximum = max(grid, math.ceil(ceiling / (grid * steps)) * grid * steps)
    text(38, top - 13, label, 17, '#0f172a', bold=True)
    for i in range(steps + 1):
        y = bottom - (bottom - top) * i / steps
        line(left, y, right, y)
        text(left - 10, y + 4, f'{maximum * i / steps:g}{unit}', 12, anchor='end')
    for s in range(0, x_max + 1, tick):
        line(x(s), top, x(s), bottom)
        text(x(s), bottom + 17, f'{s}s', 11, anchor='middle')
    for n, color in modes.items():
        for event, dash in [('snapshot_end', '6 4'), ('stream_finished', '2 4')]:
            if event in events[n]:
                t = x(events[n][event]['s'])
                line(t, top, t, bottom, color, dash)
        points = ' '.join(f'{x(r["s"]):.2f},{bottom - (bottom - top) * (r[key] / factor) / maximum:.2f}'
                          for r in samples[n] if key in r)
        parts.append(f'<polyline points="{points}" fill="none" stroke="{color}" stroke-width="2.4"/>')


panel(253, 'Snapshot rows emitted', 'snapshot_rows', 1e6, 'M')
panel(459, 'Application CDC updates delivered (cumulative)', 'cdc_updates', 1e6, 'M')
panel(665, 'CDC backlog (committed minus delivered updates)', 'cdc_backlog', 1e3, 'k')
panel(871, 'WAL retained by replication slot', 'retained_wal_bytes', 1024**3, ' GiB')
text(38, 1067, 'Markers: dashed = snapshot END, dotted = stream closed. Stop marker excluded from application CDC counts.', 14)
text(38, 1091, 'Retained WAL = pg_current_wal_lsn() − restart_lsn (slot LSN span, not pg_wal directory size); sampled roughly once per second.', 14)
peaks = {n: max((r.get('retained_wal_bytes', 0) for r in samples[n]), default=0) / 1024**3 for n in modes}
text(38, 1115, 'Measured WAL peaks: ' + '   ·   '.join(f'{n}: {v:.2f} GiB' for n, v in peaks.items()), 14)
if writer:
    text(38, 1155, 'Writer latency and throughput', 18, '#0f172a', bold=True)
    text(38, 1179, 'One row per autocommit UPDATE. Response latency excludes the client backlog; schedule-to-commit includes it.', 14)
    columns = [('mean_ms', 'Avg'), ('p50_ms', 'p50'), ('p90_ms', 'p90'), ('p99_ms', 'p99'),
               ('p999_ms', 'p99.9'), ('slowest_permille_mean_ms', 'Slowest 0.1% avg')]
    for i, (_, label) in enumerate(columns):
        text(358 + 106 * i, 1206, label, 13, anchor='middle', bold=True)
    y = 1233
    for n, report in writer.items():
        for field, label in [('response', 'SQL response'), ('scheduled_to_commit', 'Schedule to commit')]:
            text(38, y, f'{n} — {label} (ms)', 14, modes[n])
            for i, (key, _) in enumerate(columns):
                text(358 + 106 * i, y, f'{report[field][key]:.2f}', 14, anchor='middle')
            y += 24
    text(38, 1344, 'Latency includes only completed requests. The bounded queue drops excess offered work; see writer JSON for counts.', 14)
if tombstones:
    top = base_height
    text(38, top + 22, 'Snapshot rows delivered before the tombstone', 18, '#0f172a', bold=True)
    text(38, top + 46, 'Commit: last sample before the source commit (lower bound). ACK: count when the connector acknowledged it.', 14)
    scale = max(header['rows'], max(e['snapshot_rows'] for e in tombstones.values()))
    bar_left, bar_width = 135, 945
    before_commit = {}
    for i, (name, event) in enumerate(tombstones.items()):
        y = top + 78 + 96 * i
        text(38, y, name, 15, modes[name], bold=True)
        commit = events[name].get('tombstone_committed')
        before = max((r for r in samples[name] if commit and r['s'] < commit['s']),
                     key=lambda r: r['s'], default=None)
        before_commit[name] = before
        for j, (label, row) in enumerate((('Before commit', before), ('At ACK', event))):
            bar_y = y + 40 * j
            if row is None:
                text(bar_left, bar_y, f'{label}: no sample', 14)
                continue
            count = row['snapshot_rows']
            text(bar_left, bar_y, f'{label}: {count:,} rows ({count / header["rows"]:.2%}) at {row["s"]:.2f}s', 14)
            parts.append(f'<rect x="{bar_left}" y="{bar_y + 7}" width="{bar_width}" height="12" fill="#e2e8f0"/>')
            opacity = '0.55' if j == 0 else '1'
            parts.append(f'<rect x="{bar_left}" y="{bar_y + 7}" width="{bar_width * count / scale:.2f}" '
                         f'height="12" fill="{modes[name]}" opacity="{opacity}"/>')
    for i in range(5):
        text(bar_left + bar_width * i / 4, top + 263, f'{scale * i / 4 / 1e6:g}M', 12, anchor='middle')
    def delivery_rate(start, end):
        if start is None or end is None or end['s'] <= start['s']:
            return '—'
        rows = end['snapshot_rows'] - start.get('snapshot_rows', 0)
        return f'{rows / (end["s"] - start["s"]):,.0f}'

    text(38, top + 308, 'Snapshot delivery rate (rows/s)', 18, '#0f172a', bold=True)
    text(38, top + 334, 'The write window runs from load start to the last sample before tombstone commit.', 14)
    for i, name in enumerate(modes):
        text(820 + i * 175, top + 360, name, 14, modes[name], anchor='end', bold=True)
    rate_labels = ('While snapshot and writes overlap', 'Overall (snapshot BEGIN to END)',
                   'Full write window (includes time after snapshot END)')
    for i, label in enumerate(rate_labels):
        text(38, top + 384 + i * 23, label, 14)
    for i, name in enumerate(modes):
        es = events[name]
        before = before_commit.get(name)
        end = es.get('snapshot_end')
        overlap_end = min(before, end, key=lambda row: row['s']) if before and end else before
        rates = (delivery_rate(es.get('load_start'), overlap_end),
                 delivery_rate(es.get('snapshot_begin'), end),
                 delivery_rate(es.get('load_start'), before))
        for j, rate in enumerate(rates):
            text(820 + i * 175, top + 384 + j * 23, rate, 14, modes[name], anchor='end')
if has_resources:
    panel(resource_top + 30, 'Connector process CPU (100% = one core)', 'process_cpu_percent', 1, '%')
    panel(resource_top + 236, 'Connector process resident memory (RSS)', 'process_rss_bytes', 1024**2, ' MiB')
    text(38, resource_top + 416, 'Samples include the Go connector, in-process writer, and metrics; PostgreSQL is excluded.', 14)
    text(38, resource_top + 439, 'CPU is averaged over each sampling interval. RSS is sampled roughly once per second.', 14)
parts.append('</svg>')
(root / ('-nolock-comparison.svg' if args.nolock else 'comparison.svg')).write_text('\n'.join(parts) + '\n')
