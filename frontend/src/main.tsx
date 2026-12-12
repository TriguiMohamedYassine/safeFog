import React, { useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import './style.css'

type Context = {
  source: 'fog1' | 'fog2'; entity_id: string; zone_id: string; window_end: string
  features: Record<string, number | boolean>; active_local_hazards: string[]; data_quality: number
}
type Incident = {
  event_id: string; alert_id?: string; incident_id?: string; experiment_id: string
  hazard_type: string; status: string; severity: string; zone_id: string; updated_at: string
  explanation?: string; local_hazards_detected: string[]; risk_score?: number
  supporting_evidence: Record<string, unknown>
}
type Assessment = {
  worker: string; station?: string; zone: string; status: string; risk_type?: string
  eligible?: boolean; score?: number; data_quality?: number; explanation?: string
}
type Service = Record<string, number | boolean | string>
type Snapshot = {
  health: {
    broker2: boolean; bridge: boolean | null; freshness: Record<string, number | null>
    services: Record<string, Service>; bridge_ips?: Partial<Record<'fog1' | 'fog2', string>>
  }
  contexts: Context[]; series: Record<string, Context[]>; history: Incident[]; active: Incident[]
  assessments: Assessment[]; plan: {scenario: string; experiment_id: string; paused_at?: number}
}

const names: Record<string, string> = {
  normal: 'Normal operation', combustion: 'Sub-threshold combustion', escalation: 'Combustion escalation',
  recovery: 'Combustion with recovery', worker_only: 'Worker heating only', gas_only: 'Environmental gas rise only',
  inactivity: 'Benign worker inactivity', gas_exposure: 'Possible gas exposure', thermal_stress: 'Combined thermal stress',
  industrial_emergency: 'Fall with environmental fire', different_zone: 'Different zones', incompatible_time: 'Disjoint episodes',
  missing_samples: 'Missing environmental samples', duplicates: 'Duplicate contexts',
  EMERGING_COMBUSTION_RISK: 'Emerging combustion risk', POSSIBLE_WORKER_GAS_EXPOSURE: 'Possible worker gas exposure',
  COMBINED_THERMAL_STRESS_RISK: 'Combined thermal stress risk', COMBINED_INDUSTRIAL_EMERGENCY: 'Combined industrial emergency',
}
const human = (value: string) => names[value] ?? value.replaceAll('_', ' ').toLowerCase()
const clock = (value: string) => new Date(value).toLocaleTimeString([], {hour12: false})
const percent = (value?: number) => value === undefined || value === null ? '—' : String(Math.round(value * 100)) + '%'
const format = (value?: number | boolean) => typeof value === 'number' ? value.toFixed(2) : value ? 'Detected' : value === false ? 'Clear' : '—'

function useLive() {
  const [data, setData] = useState<Snapshot>()
  const [mode, setMode] = useState('Connecting')
  useEffect(() => {
    let socket: WebSocket | undefined
    let poll: ReturnType<typeof setInterval> | undefined
    let retry: ReturnType<typeof setTimeout> | undefined
    let closed = false
    async function fetchSnapshot() {
      try {
        const response = await fetch('/api/snapshot')
        if (!response.ok) throw Error()
        const payload = await response.json()
        if (!closed) { setData(payload); setMode('REST polling') }
      } catch { if (!closed) setMode('Disconnected') }
    }
    function connect() {
      socket = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/api/live')
      socket.onmessage = message => { setData(JSON.parse(message.data)); setMode('Live WebSocket') }
      socket.onopen = () => { clearInterval(poll); poll = undefined }
      socket.onclose = () => {
        if (closed) return
        if (poll === undefined) {
          void fetchSnapshot()
          poll = setInterval(fetchSnapshot, 2500)
        }
        retry = setTimeout(connect, 5000)
      }
      socket.onerror = () => socket?.close()
    }
    connect()
    return () => { closed = true; socket?.close(); clearInterval(poll); clearTimeout(retry) }
  }, [])
  return { data, mode }
}

function Signal({label, value, tone = 'quiet'}: {label: string; value: React.ReactNode; tone?: string}) {
  return <div className="signal"><span>{label}</span><strong className={tone}>{value}</strong></div>
}

function Chart({data, field, unit, color}: {data: Context[]; field: string; unit: string; color: string}) {
  const points = data.map(item => ({time: clock(item.window_end), value: item.features[field]}))
  return <div className="chart" aria-label={field + ' trend'}>
    {points.length ? <ResponsiveContainer width="100%" height={92}>
      <LineChart data={points} margin={{left: 0, right: 5, top: 4, bottom: 0}}>
        <CartesianGrid vertical={false} stroke="#2d3c36" />
        <XAxis dataKey="time" minTickGap={36} tick={{fill: '#91a59c', fontSize: 10}} tickLine={false} />
        <YAxis width={30} tick={{fill: '#91a59c', fontSize: 10}} tickLine={false} domain={['auto', 'auto']} />
        <Tooltip formatter={(value: number) => [value.toFixed(2) + ' ' + unit, human(field)]} contentStyle={{background: '#17241e', borderColor: '#43574d'}} />
        <Line type="monotone" dataKey="value" stroke={color} dot={false} strokeWidth={2} isAnimationActive={false} />
      </LineChart>
    </ResponsiveContainer> : <p className="muted">Waiting for summary windows</p>}
  </div>
}

function Monitor({worker, contexts, series}: {worker: boolean; contexts: Context[]; series: Record<string, Context[]>}) {
  const [selected, setSelected] = useState('')
  const ctx = contexts.find(item => item.entity_id === selected) ?? contexts[0]
  const values = ctx?.features ?? {}
  const points = ctx ? series[ctx.source + '/' + ctx.entity_id] ?? [] : []
  const fields = worker ? [
    ['Housing temperature', 'temp_mean', '°C'], ['Acceleration', 'acceleration', 'm/s²'],
    ['Gyroscope', 'gyroscope', 'rad/s'], ['Minimum proximity', 'proximity_min', 'm'],
  ] : [
    ['Gas indicator', 'gas_mean', 'index'], ['Smoke indicator', 'smoke_mean', 'index'],
    ['Ambient temperature', 'ambient_c', '°C'], ['Humidity', 'humidity', '%'],
  ]
  return <article className="panel monitor">
    <div className="panel-heading"><div><p className="kicker">{worker ? 'Fog node 1' : 'Fog node 2'}</p>
      <h2>{worker ? 'Worker badge' : 'Environment'}</h2></div>
      {ctx && <label className="picker" aria-label="Select entity"><select value={ctx.entity_id} onChange={e => setSelected(e.target.value)}>
        {contexts.map(item => <option key={item.entity_id}>{item.entity_id}</option>)}</select><span>Zone {ctx.zone_id}</span></label>}
    </div>
    <div className="grid grid-cols-2 gap-3">{fields.map(([label, field, unit]) =>
      <div className="trend" key={field}><span>{label}</span><strong>{format(values[field])} <small>{unit}</small></strong>
        <Chart data={points} field={field} unit={unit} color={worker ? '#77dec0' : '#e8be73'} /></div>)}</div>
    <div className="monitor-footer">
      <span>{worker ? 'Activity ' + format(values.activity) : 'Flame ' + format(values.flame)}</span>
      <span>Quality {percent(ctx?.data_quality)}</span>
      <span className={ctx?.active_local_hazards.length ? 'warning' : 'good'}>{ctx ? ctx.active_local_hazards.map(human).join(', ') || 'No local alarm' : 'Awaiting data'}</span>
    </div>
    {ctx && <details><summary>Context features</summary><pre>{JSON.stringify(values, null, 2)}</pre></details>}
  </article>
}

function Controls({plan}: {plan?: Snapshot['plan']}) {
  const [scenarios, setScenarios] = useState<string[]>(Object.keys(names).filter(key => key === key.toLowerCase()))
  const [selected, setSelected] = useState('combustion')
  const [token, setToken] = useState(() => sessionStorage.getItem('safefog-control') || '')
  const [result, setResult] = useState('')
  const [busy, setBusy] = useState(false)
  useEffect(() => { fetch('/api/scenarios').then(res => res.json()).then(body => setScenarios(body.options)).catch(() => {}) }, [])
  async function command(action: string) {
    setBusy(true)
    try {
      const response = await fetch('/api/scenario', {method: 'POST', headers: {
        'Content-Type': 'application/json', 'X-Control-Token': token,
      }, body: JSON.stringify({action, scenario: selected})})
      if (!response.ok) throw Error(response.status === 403 ? 'Enter the simulation control token.' : 'The request failed.')
      sessionStorage.setItem('safefog-control', token)
      setResult(action === 'start' ? 'Scheduled to begin in two seconds.' : 'Scenario control updated.')
    } catch (error) { setResult(error instanceof Error ? error.message : 'Dashboard backend unavailable.') }
    finally { setBusy(false) }
  }
  return <article className="panel controls" id="simulation">
    <div className="panel-heading"><div><p className="kicker">Experiment controls</p><h2>Run a simulation</h2></div>
      <span className="pill">Current · {human(plan?.scenario ?? 'normal')}</span></div>
    <div className="control-form">
      <label>Scenario<select value={selected} onChange={e => setSelected(e.target.value)}>
        {scenarios.map(name => <option value={name} key={name}>{human(name)}</option>)}</select></label>
      <label>Control token<input type="password" autoComplete="off" value={token} onChange={e => setToken(e.target.value)} /></label>
      <div className="actions"><button disabled={busy} onClick={() => command('start')}>Start experiment</button>
        <button className="secondary" disabled={busy} onClick={() => command(plan?.paused_at ? 'resume' : 'pause')}>{plan?.paused_at ? 'Resume' : 'Pause'}</button>
        <button className="secondary" disabled={busy} onClick={() => command('reset')}>Reset</button></div>
    </div>
    <p className="muted result" aria-live="polite">{result || 'Find the token with bash scripts/safefog.sh token.'}</p>
  </article>
}

function App() {
  const { data, mode } = useLive()
  const current = data?.active ?? []
  const alerts = current.filter(item => item.alert_id && item.experiment_id === data?.plan.experiment_id)
  const active = alerts.find(item => item.status !== 'INSUFFICIENT_DATA') ?? alerts[0]
  const history = data?.history ?? []
  const assessment = [...(data?.assessments ?? [])].filter(item => !active || item.risk_type === active.hazard_type)
    .sort((a, b) => Number(b.eligible ?? false) - Number(a.eligible ?? false) || (b.score ?? 0) - (a.score ?? 0))[0]
  const fusion = data?.health.services['collaborative-engine']
  const env = data?.health.services['environment-processor']
  const contexts = data?.contexts ?? []
  const workers = contexts.filter(item => item.source === 'fog1')
  const stations = contexts.filter(item => item.source === 'fog2')
  const age1 = data?.health.freshness.fog1
  const age2 = data?.health.freshness.fog2
  const node1 = age1 != null && age1 <= 5
  const node2 = age2 != null && age2 <= 5
  const local1 = workers.reduce((n, item) => n + item.active_local_hazards.length, 0)
  const local2 = stations.reduce((n, item) => n + item.active_local_hazards.length, 0)
  const preventive = active && active.hazard_type !== 'COMBINED_INDUSTRIAL_EMERGENCY' &&
    active.status !== 'INSUFFICIENT_DATA' && !active.local_hazards_detected.length
  const score = active?.risk_score ?? assessment?.score
  const bridge = data?.health.bridge
  const bridgeIps = data?.health.bridge_ips
  const transitions = history.filter(item => item.experiment_id === data?.plan.experiment_id && item.status === 'DETECTED')
  const leadTimes = transitions.flatMap(warning => {
    if (warning.hazard_type !== 'EMERGING_COMBUSTION_RISK') return []
    const alarm = transitions.filter(item => item.incident_id && item.zone_id === warning.zone_id
      && ['gas', 'smoke', 'thermal', 'fire'].includes(item.hazard_type)
      && item.updated_at > warning.updated_at).sort((a,b) => a.updated_at.localeCompare(b.updated_at))[0]
    return alarm ? [(Date.parse(alarm.updated_at) - Date.parse(warning.updated_at)) / 1000] : []
  })
  return <>
    <header><div className="shell header-inner"><a href="#" className="brand"><span className="brand-icon">◈</span><span>SafeFog<small>Industrial safety monitor</small></span></a>
      <nav><a href="#overview">Overview</a><a href="#simulation">Simulation</a><a href="#history">History</a></nav>
      <span className="pill connection"><i className={mode === 'Disconnected' ? 'dim' : ''} />{mode}</span></div></header>
    <main className="shell" id="overview">
      <div className="topline"><div><p className="kicker">Operations overview</p><h1>Safety monitoring</h1></div><span className="pill">Simulation environment</span></div>
      <section className="summary grid grid-cols-2 lg:grid-cols-5 gap-3" aria-label="System status">
        <Signal label={bridgeIps?.fog1 ? 'Fog node 1 · ' + bridgeIps.fog1 : 'Fog node 1'}
          value={node1 ? 'Context online' : 'Awaiting context'} tone={node1 ? 'good' : 'quiet'}/>
        <Signal label={bridgeIps?.fog2 ? 'Fog node 2 · ' + bridgeIps.fog2 : 'Fog node 2'}
          value={node2 ? 'Context online' : 'Awaiting context'} tone={node2 ? 'good' : 'quiet'}/>
        <Signal label="Fog 2 broker" value={data?.health.broker2 ? 'Connected' : 'Unavailable'} tone={data?.health.broker2 ? 'good' : 'quiet'}/>
        <Signal label="Inter-Fog bridge" value={bridge == null ? 'Unknown' : bridge ? 'Connected' : 'Interrupted'} tone={bridge ? 'good' : 'warning'}/>
        <Signal label="Fusion engine" value={fusion?.online ? 'Online' : 'Awaiting status'} tone={fusion?.online ? 'good' : 'quiet'}/>
      </section>
      <section className={'panel fusion ' + (preventive ? 'highlight' : '')}>
        <div className="panel-heading">
          <div><p className="kicker">Collaborative intelligence</p><h2>{active ? human(active.hazard_type) : 'Cross-node risk assessment'}</h2></div>
          <span className={'pill ' + (preventive ? 'warning' : '')}>{preventive ? 'Preventive warning' : human(active?.status ?? assessment?.status ?? 'INSUFFICIENT_DATA')}</span>
        </div>
        <div className="fusion-content">
          <div className="score"><span>Combined score</span><strong>{score == null ? '—' : score.toFixed(2)}</strong>
            <div className="gauge" role="meter" aria-label="Combined risk score" aria-valuemin={0} aria-valuemax={1} aria-valuenow={score ?? 0}><div style={{width: percent(score) === '—' ? '0%' : percent(score)}} /></div></div>
          <div><p className="explanation">{active?.explanation ?? (assessment?.eligible ? assessment.explanation : 'The engine checks for compatible observations and qualifying features from both Fog Nodes.')}</p>
            <div className="pair"><span>Fog 1 · {node1 ? local1 ? local1 + ' local alarms' : 'No local alarm' : 'Awaiting data'}</span>
              <span>Fog 2 · {node2 ? local2 ? local2 + ' local alarms' : 'No local alarm' : 'Awaiting data'}</span></div>
            <p className="muted correlations">{assessment?.status === 'COMPATIBLE' ? 'Spatial and temporal match · Zone ' + assessment.zone + ' · Data quality ' + percent(assessment.data_quality) : 'Awaiting spatially and temporally compatible observations'}{active ? ' · ' + human(active.status) : ''}</p>
          </div>
        </div>
        {active && <details><summary>Contributing features and evidence</summary><pre>{JSON.stringify(active.supporting_evidence, null, 2)}</pre></details>}
      </section>
      <div className="grid gap-4 lg:grid-cols-2">
        <Monitor worker contexts={workers} series={data?.series ?? {}} />
        <Monitor worker={false} contexts={stations} series={data?.series ?? {}} />
      </div>
      <Controls plan={data?.plan}/>
      <section className="panel" aria-label="Live architecture">
        <div className="panel-heading"><h2>Live architecture</h2><span className="pill">{fusion?.bridge_context_messages ?? 0} accepted Fog 1 contexts</span></div>
        <div className="architecture"><div><b>Worker badge</b><span>{node1 ? workers.length + ' observed' : 'Awaiting context'}</span></div><em>→</em>
          <div><b>Fog node 1</b><span>{age1 == null ? 'Awaiting data' : age1.toFixed(1) + ' s since context'}</span></div><em>→</em>
          <div><b>MQTT bridge</b><span>{bridge == null ? 'Unknown' : bridge ? 'Connected' : 'Interrupted'}</span></div><em>→</em>
          <div><b>Fog node 2</b><span>{node2 ? stations.length + ' environment stations' : 'Awaiting context'}</span></div><em>→</em>
          <div><b>Fusion engine</b><span>{alerts.length} current warnings</span></div><em>→</em><div><b>Dashboard</b><span>{mode}</span></div></div>
      </section>
      <section className="panel" id="history">
        <div className="panel-heading"><h2>Incident and warning history</h2><span className="pill">{history.length} transitions</span></div>
        <div className="table-wrap"><table><thead><tr><th>Time</th><th>Type</th><th>Zone</th><th>Severity</th><th>Lifecycle</th></tr></thead>
          <tbody>{history.slice(0, 25).map(item => <tr key={item.event_id}><td>{clock(item.updated_at)}</td><td><details><summary>{human(item.hazard_type)}</summary><p>{item.explanation}</p><pre>{JSON.stringify(item.supporting_evidence, null, 2)}</pre></details></td><td>{item.zone_id}</td><td>{human(item.severity)}</td><td>{human(item.status)}</td></tr>)}
          {!history.length && <tr><td colSpan={5}>No incident or warning transitions received.</td></tr>}</tbody>
        </table></div>
      </section>
      <section className="panel">
        <div className="panel-heading"><h2>Performance</h2><span className="pill">Live measurements</span></div>
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
          <Signal label="Fusion processing" value={fusion ? fusion.processing_ms + ' ms' : '—'}/>
          <Signal label="Environment contexts" value={env ? env.context_rate_hz + ' Hz' : '—'}/>
          <Signal label="Accepted Fog 1 context bytes" value={fusion?.bridge_context_bytes ?? '—'}/>
          <Signal label="Detection lead time" value={leadTimes.length ? leadTimes[0].toFixed(1) + ' s' : '—'}/>
          <Signal label="Duplicate contexts" value={fusion?.duplicates ?? (fusion ? 0 : '—')}/>
          <Signal label="Rejected contexts" value={fusion?.rejected_contexts ?? (fusion ? 0 : '—')}/>
          <Signal label="Fusion CPU" value={fusion ? fusion.cpu_percent + '%' : '—'}/>
          <Signal label="Fusion RSS" value={fusion ? (Number(fusion.memory_bytes) / 1048576).toFixed(1) + ' MiB' : '—'}/>
        </div>
      </section>
      <footer>SafeFog academic prototype · Experimental indicators from simulated sensors</footer>
    </main>
  </>
}

createRoot(document.getElementById('root')!).render(<App />)

