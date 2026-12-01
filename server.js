'use strict';
/* Servidor de Arrocera La Esmeralda: datos compartidos, sesiones, tiempo real y notificaciones push. */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
let webpush = null;
try { webpush = require('web-push'); } catch (e) { console.warn('[aviso] web-push no está instalado: no habrá notificaciones push. Ejecuta "npm install".'); }

const PORT = +process.env.PORT || 3000;
const DATA = process.env.DATA_DIR || path.join(__dirname, 'data');
const PUB = path.join(__dirname, 'public');
fs.mkdirSync(DATA, { recursive: true });

/* Almacenamiento: en archivos (servidor propio) o en Upstash Redis (hosting gratis sin disco permanente) */
const UP_URL = process.env.UPSTASH_REDIS_REST_URL, UP_TOK = process.env.UPSTASH_REDIS_REST_TOKEN, REMOTE = !!(UP_URL && UP_TOK);
const up = async cmd => {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOK, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd) });
  const j = await r.json();
  if (!r.ok || j.error) throw new Error(j.error || r.status);
  return j.result;
};
const rdFile = (f, d) => { try { return JSON.parse(fs.readFileSync(path.join(DATA, f), 'utf8')); } catch (e) { return d; } };
const rd = async (f, d) => { if (!REMOTE) return rdFile(f, d); const v = await up(['GET', 'esm:' + f]); return v ? JSON.parse(v) : d; };
const pending = {}; let flushP = null;
const sleep = ms => new Promise(r => setTimeout(r, ms));
function flush() {
  if (flushP) return flushP;
  flushP = (async () => {
    while (Object.keys(pending).length) {
      const f = Object.keys(pending)[0], o = pending[f]; delete pending[f];
      try { await up(['SET', 'esm:' + f, JSON.stringify(o)]); }
      catch (e) { console.error('[Upstash]', e.message); if (!(f in pending)) pending[f] = o; await sleep(3000); }
    }
    flushP = null;
  })();
  return flushP;
}
const wr = (f, o) => {
  if (REMOTE) { pending[f] = o; flush(); return; }
  const p = path.join(DATA, f); fs.writeFileSync(p + '.tmp', JSON.stringify(o)); fs.renameSync(p + '.tmp', p);
};

const ZN = ['Cultivos y Lotes', 'Recepción y Báscula', 'Secado y Silos', 'Molino y Trilla', 'Empaque y Bodega', 'Despachos y Logística', 'Mantenimiento'];
const SEV = ['Crítica', 'Preventiva', 'Informativa'];
const initial = () => ({
  co: '', users: [], f: [], al: [], imp: [], sql: '',
  roles: [{ n: 'Administrador' },
    { n: 'Operario', p: { inicio: 1, alertas: 2, registro: 0, formularios: 2, dashboard: 1, matriz: 0, reportes: 0 } },
    { n: 'Consulta', p: { inicio: 1, alertas: 1, registro: 1, formularios: 1, dashboard: 1, matriz: 1, reportes: 1 } }],
  forms: {
    'Variedades de Arroz': { cols: ['Variedad', 'Ciclo (días)', 'Rendimiento', 'Unidad'], rows: [] },
    'Agricultores y Proveedores': { cols: ['Nombre', 'Contacto', 'Municipio', 'Producto'], rows: [] },
    'Operaciones de Cosecha y Molino': { cols: ['Operación', 'Lote', 'Cantidad', 'Unidad'], rows: [] }
  }
});

// Datos de demostración: se agregan por versión, sin reemplazar ni borrar información existente.
function seedDemoData(state) {
  if ((state.demoDataSeedVersion || 0) >= 2) return false;
  state.forms = state.forms || {};
  const examples = {
    'Variedades de Arroz': [
      ['Fedearroz 2000 (DEMO)', '120-125', '6.5-7.0', 't/ha'],
      ['Fedearroz 67 (DEMO)', '115-120', '6.0-6.8', 't/ha'],
      ['F2000 (DEMO)', '125-130', '6.8-7.2', 't/ha'],
      ['Fedearroz 68 (DEMO)', '115-120', '6.2-6.9', 't/ha'],
      ['Fedearroz 70 (DEMO)', '118-123', '6.4-7.1', 't/ha'],
      ['Línea Esmeralda 01 (DEMO)', '122-128', '6.7-7.3', 't/ha'],
      ['Línea Esmeralda 02 (DEMO)', '120-126', '6.3-7.0', 't/ha'],
      ['Variedad Dorada (DEMO)', '118-124', '6.1-6.8', 't/ha'],
      ['Variedad Llanera (DEMO)', '125-130', '6.5-7.2', 't/ha'],
      ['Variedad Horizonte (DEMO)', '119-125', '6.4-7.0', 't/ha'],
      ['Variedad Primavera (DEMO)', '116-122', '6.0-6.7', 't/ha'],
      ['Variedad Fortuna (DEMO)', '121-127', '6.6-7.2', 't/ha']
    ],
    'Agricultores y Proveedores': [
      ['Finca El Recuerdo (DEMO)', 'DEMO-AG-001', 'Saldaña', 'Arroz paddy'],
      ['Asociación Nuevo Campo (DEMO)', 'DEMO-AG-002', 'Espinal', 'Arroz paddy'],
      ['Insumos del Valle (DEMO)', 'DEMO-PR-001', 'Cali', 'Fertilizantes'],
      ['Finca La Esperanza (DEMO)', 'DEMO-AG-003', 'Guamo', 'Arroz paddy'],
      ['Productores Unidos (DEMO)', 'DEMO-AG-004', 'Purificación', 'Arroz paddy'],
      ['Finca El Paraíso (DEMO)', 'DEMO-AG-005', 'Ortega', 'Arroz paddy'],
      ['Agroinsumos La 14 (DEMO)', 'DEMO-PR-002', 'Espinal', 'Semillas e insumos'],
      ['Finca Los Naranjos (DEMO)', 'DEMO-AG-006', 'Saldaña', 'Arroz paddy'],
      ['Cooperativa San Miguel (DEMO)', 'DEMO-AG-007', 'Flandes', 'Arroz paddy'],
      ['Distribuciones Agrarias (DEMO)', 'DEMO-PR-003', 'Ibagué', 'Fertilizantes'],
      ['Finca La Ilusión (DEMO)', 'DEMO-AG-008', 'Coyaima', 'Arroz paddy'],
      ['Empaques del Centro (DEMO)', 'DEMO-PR-004', 'Girardot', 'Empaques']
    ],
    'Operaciones de Cosecha y Molino': [
      ['Recepción de paddy (DEMO)', 'LOTE-DEMO-001', '12500', 'kg'],
      ['Secado de arroz (DEMO)', 'LOTE-DEMO-001', '11800', 'kg'],
      ['Trilla y clasificación (DEMO)', 'LOTE-DEMO-001', '8200', 'kg'],
      ['Recepción de paddy (DEMO)', 'LOTE-DEMO-002', '14800', 'kg'],
      ['Prelimpieza (DEMO)', 'LOTE-DEMO-002', '14500', 'kg'],
      ['Secado de arroz (DEMO)', 'LOTE-DEMO-002', '13900', 'kg'],
      ['Trilla y clasificación (DEMO)', 'LOTE-DEMO-002', '9700', 'kg'],
      ['Recepción de paddy (DEMO)', 'LOTE-DEMO-003', '11200', 'kg'],
      ['Secado de arroz (DEMO)', 'LOTE-DEMO-003', '10600', 'kg'],
      ['Trilla y clasificación (DEMO)', 'LOTE-DEMO-003', '7400', 'kg'],
      ['Empaque de arroz blanco (DEMO)', 'LOTE-DEMO-003', '7200', 'kg'],
      ['Despacho de producto terminado (DEMO)', 'LOTE-DEMO-003', '6800', 'kg']
    ]
  };
  for (const [name, rows] of Object.entries(examples)) {
    const form = state.forms[name];
    if (!form || !Array.isArray(form.rows)) continue;
    const cols = form.cols || [];
    rows.forEach(row => {
      const normalized = row.slice(0, cols.length);
      while (normalized.length < cols.length) normalized.push('');
      if (!form.rows.some(existing => JSON.stringify(existing) === JSON.stringify(normalized))) form.rows.push(normalized);
    });
  }

  state.f = Array.isArray(state.f) ? state.f : [];
  const factors = [
    ['Económico','Variación del precio de compra del arroz paddy y de los costos de transporte.','Amenaza','Alto','Corto','Revisar precios semanalmente y negociar acuerdos de suministro.'],
    ['Tecnológico','Modernización de equipos de secado y clasificación para mejorar el rendimiento.','Oportunidad','Alto','Mediano','Evaluar inversión y capacitar al personal operativo.'],
    ['Ecológico','Temporadas de lluvia pueden afectar la humedad del grano recibido.','Amenaza','Medio','Corto','Monitorear humedad y ajustar la capacidad de secado.'],
    ['Legal','Actualización de requisitos de inocuidad y etiquetado de alimentos.','Amenaza','Medio','Mediano','Mantener lista de verificación y auditorías internas.'],
    ['Social','Disponibilidad de mano de obra en temporadas de cosecha.','Amenaza','Medio','Corto','Planificar turnos y fortalecer vínculos con productores.'],
    ['Político','Programas de apoyo y asistencia técnica para productores arroceros.','Oportunidad','Medio','Largo','Consultar convocatorias y alianzas del sector.'],
    ['Económico','Incremento ficticio en los costos de energía utilizados por el molino.','Amenaza','Medio','Mediano','Comparar consumos mensuales y programar mantenimientos preventivos.'],
    ['Económico','Mayor demanda regional de arroz empacado en temporadas comerciales.','Oportunidad','Alto','Corto','Preparar inventario y coordinar los despachos.'],
    ['Tecnológico','Implementación de sensores para controlar temperatura y humedad.','Oportunidad','Alto','Largo','Realizar una prueba piloto en el área de secado.'],
    ['Tecnológico','Paradas no programadas de equipos por desgaste de componentes.','Amenaza','Alto','Corto','Actualizar el plan de mantenimiento y repuestos críticos.'],
    ['Ecológico','Disponibilidad variable de agua para actividades agrícolas.','Amenaza','Alto','Mediano','Promover uso eficiente y seguimiento del recurso hídrico.'],
    ['Ecológico','Aprovechamiento de subproductos del proceso de trilla.','Oportunidad','Medio','Mediano','Evaluar alternativas de aprovechamiento de cascarilla y salvado.'],
    ['Legal','Necesidad de fortalecer registros de trazabilidad por lote.','Amenaza','Medio','Corto','Estandarizar registros desde recepción hasta despacho.'],
    ['Legal','Oportunidad de actualizar procedimientos internos de calidad.','Oportunidad','Medio','Mediano','Programar revisión documental y capacitación.'],
    ['Social','Alianzas con asociaciones de pequeños productores.','Oportunidad','Alto','Largo','Definir acuerdos de compra y acompañamiento técnico.'],
    ['Social','Rotación de personal durante los picos de cosecha.','Amenaza','Medio','Corto','Preparar inducciones y turnos de respaldo.'],
    ['Político','Cambios en programas de apoyo al sector agropecuario.','Amenaza','Medio','Largo','Hacer seguimiento a comunicados y convocatorias oficiales.'],
    ['Político','Participación en iniciativas locales de fortalecimiento agroindustrial.','Oportunidad','Medio','Largo','Identificar alianzas con entidades y asociaciones regionales.']
  ];
  factors.forEach((x, i) => {
    const id = 990001 + i;
    if (!state.f.some(item => item.id === id)) state.f.push({ id, cat:x[0], desc:x[1]+' (DATO FICTICIO DE PRUEBA)', tipo:x[2], imp:x[3], pl:x[4], ctrl:x[5] });
  });

  state.al = Array.isArray(state.al) ? state.al : [];
  const now = Date.now();
  const alerts = [
    ['Recepción y Báscula','Preventiva','Verificar calibración de la báscula antes del siguiente turno.',false,'Activa'],
    ['Secado y Silos','Informativa','Revisar el registro de humedad del lote DEMO-001.',false,'En revisión'],
    ['Mantenimiento','Crítica','Ejemplo de prueba: inspeccionar el sistema de ventilación del secador.',true,'Resuelta'],
    ['Cultivos y Lotes','Preventiva','Confirmar que el lote DEMO-002 tenga completa su ficha de recepción.',false,'Activa'],
    ['Recepción y Báscula','Informativa','Revisar que los comprobantes de pesaje de prueba estén archivados.',false,'Resuelta'],
    ['Secado y Silos','Crítica','Registro de demostración: temperatura del secador fuera del rango definido.',true,'En revisión'],
    ['Molino y Trilla','Preventiva','Programar revisión de zarandas antes del procesamiento del lote DEMO-003.',false,'Activa'],
    ['Empaque y Bodega','Informativa','Verificar disponibilidad de material de empaque para el turno siguiente.',false,'Activa'],
    ['Despachos y Logística','Preventiva','Confirmar programación ficticia de despacho del lote DEMO-002.',false,'Resuelta'],
    ['Mantenimiento','Preventiva','Registrar inspección de rutina de bandas transportadoras.',false,'Activa'],
    ['Cultivos y Lotes','Informativa','Actualizar el seguimiento de humedad del lote DEMO-003.',false,'En revisión'],
    ['Molino y Trilla','Crítica','Alerta de prueba: revisar el funcionamiento del sistema de extracción de polvo.',true,'Activa'],
    ['Empaque y Bodega','Preventiva','Realizar conteo de inventario de sacos y etiquetas de demostración.',false,'Resuelta'],
    ['Despachos y Logística','Informativa','Verificar los datos de la orden ficticia de salida DEMO-004.',false,'Activa'],
    ['Recepción y Báscula','Preventiva','Revisar limpieza del área de pesaje al cierre del turno.',false,'En revisión']
  ];
  alerts.forEach((x, i) => {
    const id = 990101 + i;
    if (state.al.some(item => item.id === id)) return;
    const ts = now - (i + 1) * 3600000;
    const history = [{ ts, u:'DEMO', est:'Activa' }];
    if (x[4] !== 'Activa') history.push({ ts:ts + 60000, u:'DEMO', est:x[4] });
    state.al.push({ id, zona:x[0], sev:x[1], desc:x[2]+' (DATO FICTICIO)', stop:x[3], user:'DEMO', ts, est:x[4], hist:history });
  });
  state.demoDataSeeded = true;
  state.demoDataSeedVersion = 2;
  return true;
}

let db, sess, subs, vapid = null;
const st = () => db.state;
const saveDb = () => { db.rev++; wr('db.json', db); broadcast(); };

/* ---------- claves VAPID (identifican a tu servidor ante Google/Apple/Mozilla) ---------- */
async function setupVapid() {
  if (!webpush) return;
  if (process.env.VAPID_PUBLIC && process.env.VAPID_PRIVATE) vapid = { publicKey: process.env.VAPID_PUBLIC, privateKey: process.env.VAPID_PRIVATE };
  else vapid = await rd('vapid.json', null);
  if (!vapid) { vapid = webpush.generateVAPIDKeys(); wr('vapid.json', vapid); }
  webpush.setVapidDetails(process.env.CONTACT_EMAIL ? 'mailto:' + process.env.CONTACT_EMAIL : 'mailto:admin@example.com', vapid.publicKey, vapid.privateKey);
}

/* ---------- contraseñas ---------- */
const hash = p => { const s = crypto.randomBytes(16).toString('hex'); return 'h:' + s + ':' + crypto.scryptSync(String(p), s, 32).toString('hex'); };
const check = (p, h) => {
  if (!h) return false;
  if (h.startsWith('h:')) {
    const [, s, x] = h.split(':');
    try { return crypto.timingSafeEqual(crypto.scryptSync(String(p), s, 32), Buffer.from(x, 'hex')); } catch (e) { return false; }
  }
  return String(p) === h;
};
const nn = s => String(s == null ? '' : s).trim().toLowerCase();
const cl = (s, n) => String(s == null ? '' : s).replace(/[<>]/g, '').slice(0, n);

/* ---------- permisos (igual que en la app) ---------- */
const isAdm = u => u.rol === 'Administrador';
const MAX_ADMINS = 5;
const adminCount = users => users.filter(u => u.rol === 'Administrador').length;
const lvl = (u, s) => {
  if (isAdm(u)) return 2;
  const r = st().roles.find(x => x.n === u.rol);
  return r && r.p && r.p[s] != null ? +r.p[s] : 0;
};
const viewFor = u => {
  const o = JSON.parse(JSON.stringify(st()));
  if (!isAdm(u)) o.users = o.users.map(x => ({ ...x, pw: '' }));
  return o;
};

/* ---------- sesiones ---------- */
const DAYS30 = 30 * 864e5;
const newSession = u => { const t = crypto.randomBytes(32).toString('hex'); sess[t] = { u: u.u, exp: Date.now() + DAYS30 }; wr('sessions.json', sess); return t; };
const authUser = (req, url) => {
  const h = req.headers.authorization || '';
  const t = h.startsWith('Bearer ') ? h.slice(7) : url.searchParams.get('t');
  const s = t && sess[t];
  if (!s) return null;
  if (s.exp < Date.now()) { delete sess[t]; return null; }
  const u = st().users.find(x => x.u === s.u);
  return u && !u.bl ? u : null;
};
const tries = new Map();
const tooMany = ip => { const n = Date.now(), a = (tries.get(ip) || []).filter(x => n - x < 3e5); tries.set(ip, a); return a.length >= 10; };
const fail = ip => { const a = tries.get(ip) || []; a.push(Date.now()); tries.set(ip, a); };

/* ---------- tiempo real (SSE) ---------- */
const clients = new Set();
function broadcast() { for (const r of clients) { try { r.write('data: ' + db.rev + '\n\n'); } catch (e) { clients.delete(r); } } }
setInterval(() => { for (const r of clients) { try { r.write(': ping\n\n'); } catch (e) { clients.delete(r); } } }, 25000);

/* ---------- aplicar cambios de un cliente ---------- */
const cleanF = x => ({
  id: +x.id || Date.now() * 1000 + Math.floor(Math.random() * 1000),
  cat: cl(x.cat, 40), desc: cl(x.desc, 600), tipo: cl(x.tipo, 20), imp: cl(x.imp, 10), pl: cl(x.pl, 10), ctrl: cl(x.ctrl, 600)
});
const cleanH = h => ({ ts: +h.ts || Date.now(), u: cl(h.u, 60), est: cl(h.est, 24) });

function applyChanges(user, ch) {
  const S = st(), news = [];
  const adm = isAdm(user);

  if (adm) {
    if ('co' in ch) S.co = cl(ch.co, 120);
    if ('sql' in ch) S.sql = cl(ch.sql, 200);
    if (Array.isArray(ch.imp)) S.imp = ch.imp.map(x => cl(x, 120));
    if (Array.isArray(ch.roles)) S.roles = ch.roles.filter(r => r && r.n).map(r => r.n === 'Administrador' ? { n: 'Administrador' } : { n: cl(r.n, 40), p: r.p && typeof r.p === 'object' ? r.p : {} });
    if (Array.isArray(ch.users)) {
      const old = S.users, out = ch.users.filter(x => x && x.u).map(x => {
        const prev = old.find(o => o.u === x.u);
        let pw = x.pw;
        if (!pw && prev) pw = prev.pw;
        else if (pw && !String(pw).startsWith('h:')) pw = hash(pw);
        else if (pw && prev && pw !== prev.pw) pw = prev.pw; // un "h:" enviado a mano no se acepta como nuevo
        return { u: cl(x.u, 40), n: cl(x.n, 80), em: cl(x.em, 120), pw: pw || hash(crypto.randomBytes(8).toString('hex')), rol: cl(x.rol, 40), bl: !!x.bl };
      });
      if (adminCount(out) > MAX_ADMINS) throw Object.assign(new Error('Solo pueden existir cinco administradores.'), { status: 400 });
      const me = out.find(x => x.u === user.u);
      if (me && me.rol === 'Administrador' && !me.bl && out.some(x => x.rol === 'Administrador' && !x.bl)) S.users = out; // nunca dejar la planta sin administrador
    }
  } else if (Array.isArray(ch.users)) { // un usuario normal solo puede cambiar su propio nombre, correo y contraseña
    const mine = ch.users.find(x => x && x.u === user.u), cur = S.users.find(x => x.u === user.u);
    if (mine && cur) {
      cur.n = cl(mine.n, 80) || cur.n; cur.em = cl(mine.em, 120) || cur.em;
      if (mine.pw && String(mine.pw).length >= 6 && !String(mine.pw).startsWith('h:')) cur.pw = hash(mine.pw);
    }
  }

  if (lvl(user, 'formularios') >= 2) {
    if (ch.fm && typeof ch.fm === 'object') for (const [n, f] of Object.entries(ch.fm)) {
      if (f && Array.isArray(f.cols) && Array.isArray(f.rows) && f.rows.length < 50000)
        S.forms[cl(n, 120)] = { cols: f.cols.map(c => cl(c, 80)), rows: f.rows.map(r => (Array.isArray(r) ? r : []).map(c => cl(c, 500))) };
    }
    if (Array.isArray(ch.fmDel)) ch.fmDel.forEach(n => { delete S.forms[n]; });
  }

  if (ch.f && lvl(user, 'registro') >= 2) {
    (ch.f.up || []).forEach(x => { const c = cleanF(x), i = S.f.findIndex(y => y.id === c.id); if (i < 0) S.f.push(c); else S.f[i] = c; });
    if (ch.f.del && ch.f.del.length) S.f = S.f.filter(y => !ch.f.del.includes(y.id));
  }

  if (ch.al && lvl(user, 'alertas') >= 2) {
    (ch.al.up || []).forEach(a => {
      const id = +a.id || Date.now() * 1000 + Math.floor(Math.random() * 1000), ex = S.al.find(y => y.id === id);
      const hist = (Array.isArray(a.hist) ? a.hist : []).slice(-200).map(cleanH);
      if (!ex) {
        const n = {
          id, zona: ZN.includes(a.zona) ? a.zona : ZN[0], sev: SEV.includes(a.sev) ? a.sev : 'Informativa', desc: cl(a.desc, 240), stop: !!a.stop,
          user: user.u, ts: +a.ts || Date.now(), est: 'Activa', hist: [{ ts: +a.ts || Date.now(), u: user.u, est: 'Activa' }]
        };
        hist.slice(1).forEach(h => { n.hist.push({ ...h, u: user.u }); });
        n.est = n.hist[n.hist.length - 1].est;
        S.al.unshift(n); news.push(n);
      } else { // se une el historial: si dos personas cambian el estado a la vez, no se pierde ninguno
        const known = new Set(ex.hist.map(h => h.ts + '|' + h.est));
        hist.filter(h => !known.has(h.ts + '|' + h.est)).forEach(h => ex.hist.push({ ...h, u: user.u }));
        ex.hist.sort((a, b) => a.ts - b.ts);
        ex.est = ex.hist[ex.hist.length - 1].est;
      }
    });
    if (ch.al.del && ch.al.del.length && adm) S.al = S.al.filter(y => !ch.al.del.includes(y.id));
  }
  return news;
}

/* ---------- notificaciones push ---------- */
function pushAlerts(list, by) {
  if (!webpush || !list.length) return;
  for (const a of list) {
    const ico = a.sev === 'Crítica' ? '🔴' : a.sev === 'Preventiva' ? '🟡' : '🟢';
    const payload = JSON.stringify({
      title: ico + ' Alerta ' + a.sev.toLowerCase() + ' · ' + a.zona,
      body: a.desc + (a.stop ? ' — Requiere detención' : '') + ' (' + a.user + ')',
      tag: 'al' + a.id, url: '/#alertas'
    });
    for (const [ep, s] of Object.entries(subs)) {
      if (s.u === by) continue;
      const u = st().users.find(x => x.u === s.u);
      if (!u || u.bl || !lvl(u, 'alertas')) continue;
      webpush.sendNotification(s.sub, payload, { TTL: 86400, urgency: a.sev === 'Crítica' ? 'high' : 'normal' }).catch(e => {
        if (e && (e.statusCode === 404 || e.statusCode === 410)) { delete subs[ep]; wr('subs.json', subs); }
      });
    }
  }
}

/* ---------- utilidades HTTP ---------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.css': 'text/css; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.json': 'application/json', '.png': 'image/png', '.ico': 'image/x-icon', '.webmanifest': 'application/manifest+json' };
const send = (res, code, obj) => { const b = JSON.stringify(obj); res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(b); };
const body = req => new Promise((ok, no) => {
  let n = 0; const c = [];
  req.on('data', d => { n += d.length; if (n > 25e6) { no(new Error('grande')); req.destroy(); } else c.push(d); });
  req.on('end', () => { try { ok(c.length ? JSON.parse(Buffer.concat(c).toString('utf8')) : {}); } catch (e) { no(e); } });
  req.on('error', no);
});

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x'), p = url.pathname;
  const ip = (req.headers['x-forwarded-for'] || '').split(',')[0].trim() || req.socket.remoteAddress;
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'same-origin');
  try {
    if (p === '/healthz') return send(res, 200, { ok: true });

    if (p.startsWith('/api/')) {
      if (p === '/api/vapid') return send(res, 200, { key: vapid ? vapid.publicKey : '' });

      if (p === '/api/register' && req.method === 'POST') {
        if (tooMany(ip)) return send(res, 429, { error: 'Demasiados intentos. Espera 5 minutos.', field: 'pw' });
        const d = await body(req), S = st();
        const n = cl(d.n, 80).trim(), em = cl(d.em, 120).trim(), u = cl(d.u, 40).trim(), pw = String(d.pw || '');
        if (!n || !em || !u || !pw) return send(res, 400, { error: 'Completa todos los campos.' });
        if (!/^[^ @]+@[^ @]+[.][^ @]+$/.test(em)) return send(res, 400, { error: 'Correo no válido.', field: 'em' });
        if (pw.length < 6) return send(res, 400, { error: 'La contraseña debe tener mínimo 6 caracteres.', field: 'pw' });
        if (S.users.some(x => nn(x.u) === nn(u))) return send(res, 409, { error: 'Ese usuario ya existe.', field: 'u' });
        if (!S.roles.some(r => r.n === 'Consulta')) S.roles.push({ n: 'Consulta', p: { inicio: 1, alertas: 1, registro: 1, formularios: 1, dashboard: 1, matriz: 1, reportes: 1 } });
        S.users.push({ u, n, em, pw: hash(pw), rol: 'Consulta', bl: false });
        saveDb();
        return send(res, 201, { ok: true });
      }

      if (p === '/api/setup' && req.method === 'POST') {
        const d = await body(req), S = st();
        if (adminCount(S.users) >= MAX_ADMINS) return send(res, 409, { error: 'Se alcanzó el límite máximo de cinco administradores.', field: 'u' });
        const u = cl(d.u, 40), n = cl(d.n, 80), em = cl(d.em, 120), pw = String(d.pw || '');
        if (!u || !n || !/^[^ @]+@[^ @]+[.][^ @]+$/.test(em)) return send(res, 400, { error: 'Completa nombre, correo y usuario válidos.', field: 'n' });
        if (pw.length < 6) return send(res, 400, { error: 'La contraseña debe tener mínimo 6 caracteres.', field: 'pw' });
        if (S.users.some(x => nn(x.u) === nn(u))) return send(res, 409, { error: 'Ese usuario ya existe.', field: 'u' });
        if (S.users.some(x => nn(x.em) === nn(em))) return send(res, 409, { error: 'Ese correo ya está registrado.', field: 'em' });
        const created = { u, n, em, pw: hash(pw), rol: 'Administrador', bl: false };
        S.users.push(created);
        saveDb();
        return send(res, 200, { token: newSession(created), user: u, rev: db.rev, state: viewFor(created) });
      }

      if (p === '/api/login' && req.method === 'POST') {
        if (tooMany(ip)) return send(res, 429, { error: 'Demasiados intentos. Espera 5 minutos.', field: 'pw' });
        const d = await body(req), S = st();
        if (!S.users.length) return send(res, 404, { error: 'Aún no hay un administrador registrado. Usa Registro de Administrador.', field: 'u' });
        const u = S.users.find(x => nn(x.u) === nn(d.u));
        if (!u || !check(d.pw, u.pw)) { fail(ip); return send(res, 401, { error: 'Usuario o contraseña incorrectos.', field: 'pw' }); }
        if (u.bl) return send(res, 403, { error: 'Usuario bloqueado. Contacta al administrador.', field: 'u' });
        if (!u.pw.startsWith('h:')) { u.pw = hash(d.pw); wr('db.json', db); }
        return send(res, 200, { token: newSession(u), user: u.u, rev: db.rev, state: viewFor(u) });
      }

      if (p === '/api/recover' && req.method === 'POST') {
        if (tooMany(ip)) return send(res, 429, { error: 'Demasiados intentos. Espera 5 minutos.', field: 'pw' });
        const d = await body(req), S = st();
        const u = S.users.find(x => nn(x.u) === nn(d.u) && nn(x.em) === nn(d.em));
        if (!u) { fail(ip); return send(res, 400, { error: 'Usuario o correo no coinciden.', field: 'em' }); }
        if (u.bl) return send(res, 403, { error: 'Usuario bloqueado. Contacta al administrador.', field: 'u' });
        const pw = String(d.pw || '');
        if (pw.length < 6) return send(res, 400, { error: 'La contraseña debe tener mínimo 6 caracteres.', field: 'pw' });
        u.pw = hash(pw);
        saveDb();
        return send(res, 200, { ok: true });
      }

      const user = authUser(req, url);
      if (!user) return send(res, 401, { error: 'Sesión no válida.' });

      if (p === '/api/state') return send(res, 200, { rev: db.rev, state: viewFor(user) });

      if (p === '/api/sync' && req.method === 'POST') {
        try {
          const d = await body(req), news = applyChanges(user, d.changes || {});
          saveDb(); pushAlerts(news, user.u);
          return send(res, 200, { rev: db.rev, state: viewFor(user) });
        } catch (e) {
          if (e.status) return send(res, e.status, { error: e.message });
          throw e;
        }
      }

      if (p === '/api/events') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
        res.write('retry: 4000\n\n'); clients.add(res); req.on('close', () => clients.delete(res)); return;
      }

      if (p === '/api/push/subscribe' && req.method === 'POST') {
        const d = await body(req);
        if (!d.sub || !d.sub.endpoint) return send(res, 400, { error: 'Suscripción no válida.' });
        subs[d.sub.endpoint] = { u: user.u, sub: d.sub }; wr('subs.json', subs);
        return send(res, 200, { ok: true });
      }

      if (p === '/api/logout' && req.method === 'POST') {
        const d = await body(req), t = (req.headers.authorization || '').slice(7);
        delete sess[t]; wr('sessions.json', sess);
        if (d.endpoint && subs[d.endpoint] && subs[d.endpoint].u === user.u) { delete subs[d.endpoint]; wr('subs.json', subs); }
        return send(res, 200, { ok: true });
      }
      return send(res, 404, { error: 'No existe.' });
    }

    /* archivos de la app */
    let f = p === '/' ? '/index.html' : p;
    const fp = path.normalize(path.join(PUB, f));
    if (!fp.startsWith(PUB) || !fs.existsSync(fp) || fs.statSync(fp).isDirectory()) { res.writeHead(404); return res.end('No encontrado'); }
    const ext = path.extname(fp);
    const h = { 'Content-Type': MIME[ext] || 'application/octet-stream' };
    if (ext === '.html' || f === '/sw.js') h['Cache-Control'] = 'no-cache';
    res.writeHead(200, h); fs.createReadStream(fp).pipe(res);
  } catch (e) {
    if (!res.headersSent) send(res, 400, { error: 'Solicitud no válida.' });
  }
});

(async () => {
  console.log('[inicio] Node ' + process.version + '; Redis configurado: ' + (REMOTE ? 'sí' : 'no') + '; puerto: ' + PORT);
  console.log('[inicio] Cargando base de datos...');
  db = (await rd('db.json', null)) || { rev: 1, state: initial() };
  if (seedDemoData(db.state)) { db.rev = (db.rev || 0) + 1; wr('db.json', db); }
  console.log('[inicio] Base de datos cargada.');
  console.log('[inicio] Cargando sesiones...');
  sess = await rd('sessions.json', {});
  console.log('[inicio] Sesiones cargadas.');
  console.log('[inicio] Cargando suscripciones...');
  subs = await rd('subs.json', {});
  console.log('[inicio] Suscripciones cargadas.');
  console.log('[inicio] Configurando notificaciones push...');
  await setupVapid();
  console.log('[inicio] Notificaciones push configuradas.');
  server.listen(PORT, () => console.log('Arrocera La Esmeralda en el puerto ' + PORT + (REMOTE ? ' (datos en Upstash)' : ' (datos en archivos)')));
})().catch(e => { console.log('[ERROR DE INICIO]', e && (e.stack || e.message || e)); process.exit(1); });
for (const sg of ['SIGTERM', 'SIGINT']) process.on(sg, async () => { try { await flush(); } catch (e) {} process.exit(0); });
