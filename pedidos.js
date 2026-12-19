'use strict';

// ─── Pedido médico do exame agendado (17/12/2026) ───────────────────────────────────
// O tutor manda o pedido do veterinário na conversa; a recepção marca "este é o pedido" e diz o dia do
// exame. O CRM guarda (contato, arquivo, pet, dia, hora, tipo) e, com isso:
//   1. mostra a lista dos próximos dias (aba Pedidos do CRM e botão Próximos da Fila TC/RM);
//   2. de manhã manda ao grupo da equipe (chip XR Staff) os exames do dia com o arquivo de cada pedido;
//   3. no dia, quando a recepção cria o pedido no CFAZ (a ficha), cruza pet/tutor/telefone e sobe o
//      arquivo nos anexos do pedido do CFAZ sozinho. Sem certeza, só sugere (botão na Fila).
// Nada é apagado no CFAZ. O anexo só sobe uma vez por pedido.

const fs = require('fs');
const path = require('path');
const http = require('http');
const https = require('https');
const crypto = require('crypto');

const CAL_TC = 2713, CAL_RM = 2731;
const TIPO_DO_CAL = { [CAL_TC]: 'TC', [CAL_RM]: 'RM' };
const STAFF_INSTANCE = process.env.PEDIDOS_INSTANCE || process.env.ALERTA_INSTANCE || 'xr-staff';
const CHIPS = { 'xr-staff': 'XR Staff', 'xr-whatsapp': 'Recepção' };   // chips que podem fazer o envio ao grupo

module.exports = function montar(ctx) {
  const { db, MEDIA_DIR, cfaz, cfazEventos, EVO_BASE, EVO_KEY } = ctx;
  const log = (...a) => console.log('[PEDIDOS]', ...a);
  const erro = (...a) => console.error('[PEDIDOS]', ...a);

  db.exec(`CREATE TABLE IF NOT EXISTS pedidos_exame (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    contato_id INTEGER NOT NULL,
    msg_id INTEGER,
    media_path TEXT NOT NULL,
    nome_arquivo TEXT DEFAULT '',
    pet TEXT DEFAULT '', tutor TEXT DEFAULT '', telefone TEXT DEFAULT '',
    tipo TEXT DEFAULT '',
    data_exame TEXT NOT NULL,
    hora TEXT DEFAULT '',
    evento_id INTEGER,
    status TEXT NOT NULL DEFAULT 'aguardando',
    cfaz_request_id TEXT DEFAULT '',
    cfaz_archive_id TEXT DEFAULT '',
    anexado_em TEXT DEFAULT '',
    anexo_erro TEXT DEFAULT '',
    anexo_origem TEXT DEFAULT '',
    enviado_grupo_em TEXT DEFAULT '',
    obs TEXT DEFAULT '',
    criado_em TEXT DEFAULT (datetime('now','localtime')),
    criado_por TEXT DEFAULT ''
  )`);
  try { db.exec('CREATE INDEX IF NOT EXISTS idx_pedidos_data ON pedidos_exame(data_exame)'); } catch {}
  for (const col of ['conferido INTEGER DEFAULT 0', "conferido_em TEXT DEFAULT ''", "conferido_por TEXT DEFAULT ''"]) { try { db.exec('ALTER TABLE pedidos_exame ADD COLUMN ' + col); } catch {} }
  db.exec("CREATE TABLE IF NOT EXISTS pedidos_ignorados (msg_id INTEGER PRIMARY KEY, contato_id INTEGER, quando TEXT DEFAULT (datetime('now','localtime')), quem TEXT DEFAULT '')");
  try { db.exec('CREATE INDEX IF NOT EXISTS idx_pedidos_contato ON pedidos_exame(contato_id)'); } catch {}
  db.exec('CREATE TABLE IF NOT EXISTS pedidos_config (key TEXT PRIMARY KEY, value TEXT)');

  const cfgGet = (k, def) => { const r = db.prepare('SELECT value FROM pedidos_config WHERE key = ?').get(k); return r ? r.value : (def === undefined ? '' : def); };
  const cfgSet = (k, v) => db.prepare('INSERT INTO pedidos_config (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value').run(k, String(v));
  const chipAtual = () => { const c = cfgGet('instancia', STAFF_INSTANCE); return CHIPS[c] ? c : STAFF_INSTANCE; };

  // ─── datas (sempre no horário de Brasília) ───────────────────────────────────────
  const fmtSP = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Sao_Paulo', year: 'numeric', month: '2-digit', day: '2-digit' });
  const fmtHora = new Intl.DateTimeFormat('pt-BR', { timeZone: 'America/Sao_Paulo', hour: '2-digit', minute: '2-digit', hour12: false });
  const hojeSP = (mais) => { const d = new Date(); if (mais) d.setDate(d.getDate() + mais); return fmtSP.format(d); };
  const agoraHM = () => fmtHora.format(new Date()).replace(/^24/, '00');
  const agoraStr = () => new Date().toLocaleString('sv-SE', { timeZone: 'America/Sao_Paulo' }).slice(0, 19);
  const ddmm = iso => String(iso || '').slice(8, 10) + '/' + String(iso || '').slice(5, 7);
  const isoParaBR = iso => ddmm(iso) + '/' + String(iso || '').slice(0, 4);
  const DIAS = ['domingo', 'segunda-feira', 'terça-feira', 'quarta-feira', 'quinta-feira', 'sexta-feira', 'sábado'];
  const diaSemana = iso => DIAS[new Date(iso + 'T12:00:00-03:00').getDay()];

  // ─── texto ─────────────────────────────────────────────────────────────────────
  const norm = s => String(s || '').toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/[^a-z0-9 ]+/g, ' ').replace(/\s+/g, ' ').trim();
  const digitos = tel => String(tel || '').replace(/\D/g, '');
  const fimTel = tel => { const d = digitos(tel); return d.length >= 8 ? d.slice(-8) : ''; };
  const petDoNomeCfaz = nome => { const s = String(nome || ''); return s.includes(',') ? s.split(',')[0].trim() : s.trim(); };
  const primeiroNome = s => norm(s).split(' ')[0] || '';

  function extDe(p) { return path.extname(String(p || '')).toLowerCase(); }
  function mimeDe(p) {
    const e = extDe(p);
    return e === '.pdf' ? 'application/pdf' : (e === '.jpg' || e === '.jpeg') ? 'image/jpeg' : e === '.png' ? 'image/png' : e === '.webp' ? 'image/webp' : 'application/octet-stream';
  }
  function arquivoServeDePedido(m) {
    if (!m || !m.media_path) return false;
    if (m.tipo === 'image') return true;
    if (m.tipo === 'document') return /\.(pdf|jpe?g|png|webp)$/i.test(m.media_path);
    return false;
  }

  // ─── leitura ───────────────────────────────────────────────────────────────────
  const COLS = 'p.*, c.nome AS contato_nome, c.pet_nome AS contato_pet';
  function completar(p) {
    if (!p) return p;
    p.url = '/media/' + p.media_path;
    p.ext = extDe(p.media_path).replace('.', '');
    p.eh_pdf = p.ext === 'pdf';
    p.fora_grupo = p.tipo === 'Outro';
    return p;
  }
  function porId(id) { return completar(db.prepare(`SELECT ${COLS} FROM pedidos_exame p LEFT JOIN contatos c ON c.id = p.contato_id WHERE p.id = ?`).get(id)); }
  // 18/12/2026: pedido de outra agenda (ultrassom, RX...) fica com tipo 'Outro' e NÃO entra no grupo Tomo e RM, na Fila nem no cruzamento do CFAZ
  // (no 1º envio real, 18/12, foram 2 pacientes de US no grupo porque a janela abria para qualquer agenda).
  function listar(de, ate, comCancelados, comOutros) {
    const rows = db.prepare(`SELECT ${COLS} FROM pedidos_exame p LEFT JOIN contatos c ON c.id = p.contato_id WHERE p.data_exame >= ? AND p.data_exame <= ? ${comCancelados ? '' : "AND p.status != 'cancelado'"} ${comOutros ? '' : "AND p.tipo != 'Outro'"} ORDER BY p.data_exame, p.hora, p.id`).all(de, ate);
    return rows.map(completar);
  }
  function doContato(contatoId) {
    return db.prepare(`SELECT ${COLS} FROM pedidos_exame p LEFT JOIN contatos c ON c.id = p.contato_id WHERE p.contato_id = ? AND p.status != 'cancelado' ORDER BY p.data_exame DESC, p.id DESC`).all(contatoId).map(completar);
  }

  // ─── mais de um pedido do mesmo paciente (17/12/2026, pedido do Thiago) ───────────────
  // O CRM NUNCA escolhe entre pedidos (anexar o errado = esquecer um segmento ou fazer exame a mais). Quando o mesmo
  // exame tem 2+ arquivos marcados, ou a conversa tem outro pedido lido pela IA que ninguém marcou, o exame fica
  // "a conferir": aviso na aba Pedidos, na Fila, na mensagem do grupo, e o anexo automático no CFAZ espera a recepção
  // clicar "conferido" (com observação para a equipe, se quiser).
  const chaveExame = p => p.contato_id + '|' + p.data_exame;
  function irmaos(p) {
    return db.prepare(`SELECT ${COLS} FROM pedidos_exame p LEFT JOIN contatos c ON c.id = p.contato_id WHERE p.contato_id = ? AND p.data_exame = ? AND p.status != 'cancelado' ORDER BY p.id`).all(p.contato_id, p.data_exame).map(completar);
  }
  // Pedidos lidos pela IA na conversa que ninguém marcou nem descartou (marcação desfeita = descartado).
  function outrosNaConversa(contatoId, grupo) {
    const marcados = new Set(db.prepare('SELECT msg_id FROM pedidos_exame WHERE contato_id = ?').all(contatoId).map(r => r.msg_id));
    const ignorados = new Set(db.prepare('SELECT msg_id FROM pedidos_ignorados WHERE contato_id = ?').all(contatoId).map(r => r.msg_id));
    const pets = (grupo || []).map(p => norm(p.pet)).filter(Boolean);
    const rows = db.prepare(`SELECT m.id, m.created_at, a.dados FROM mensagens m JOIN anexos_lidos a ON a.msg_id = m.id WHERE m.contato_id = ? AND m.direcao = 'in' AND a.tipo = 'pedido_exame' AND m.created_at >= datetime('now','localtime','-120 days') ORDER BY m.created_at`).all(contatoId);
    const out = [];
    for (const r of rows) {
      if (marcados.has(r.id) || ignorados.has(r.id)) continue;
      let d = {}; try { d = r.dados ? JSON.parse(r.dados) : {}; } catch {}
      const pet = norm((d.paciente || {}).nome);
      if (pet && pets.length && !pets.some(x => x === pet || x.includes(pet) || pet.includes(x))) continue;   // outro paciente da mesma clínica
      out.push({ msg_id: r.id, created_at: r.created_at, pet: String((d.paciente || {}).nome || '').trim(), exames: (Array.isArray(d.exames) ? d.exames : []).map(e => String(e.exame || '').trim()).filter(Boolean) });
    }
    return out;
  }
  function alertaExame(grupo) {
    if (!grupo || !grupo.length) return null;
    const outros = outrosNaConversa(grupo[0].contato_id, grupo);
    const conferidoEm = grupo.every(p => p.conferido) ? grupo.map(p => p.conferido_em || '').sort().pop() : '';
    const novos = conferidoEm ? outros.filter(o => String(o.created_at) > conferidoEm) : outros;
    const partes = [];
    if (grupo.length > 1 && !conferidoEm) partes.push(grupo.length + ' arquivos marcados como pedido');
    if (novos.length) partes.push((conferidoEm ? 'chegou depois de conferido: ' : '') + novos.length + ' outro' + (novos.length > 1 ? 's' : '') + ' pedido' + (novos.length > 1 ? 's' : '') + ' na conversa sem marcar (' + novos.map(o => ddmm(o.created_at) + (o.exames.length ? ': ' + o.exames.join(', ') : '')).join('; ') + ')');
    if (!partes.length) return null;
    return { texto: partes.join(' · ') + '. Conferir qual vale antes do exame.', marcados: grupo.length, novos: novos.length, conferido_em: conferidoEm };
  }
  function conferir(id, quem, obs) {
    const p = porId(id);
    if (!p) throw Object.assign(new Error('Pedido não encontrado'), { status: 404 });
    const g = irmaos(p), agora = agoraStr();
    for (const x of g) db.prepare('UPDATE pedidos_exame SET conferido = 1, conferido_em = ?, conferido_por = ? WHERE id = ?').run(agora, String(quem || '').slice(0, 60), x.id);
    if (obs !== undefined && String(obs).trim()) db.prepare('UPDATE pedidos_exame SET obs = ? WHERE id = ?').run(String(obs).trim().slice(0, 300), g[0].id);
    proximosCache.em = 0;
    log(`exame ${p.pet} ${p.data_exame} conferido (${g.length} arquivo(s))${quem ? ' por ' + quem : ''}${obs ? ': ' + String(obs).slice(0, 80) : ''}`);
    return { ok: true, pedidos: irmaos(p) };
  }
  function ignorarMsg(msgId, quem, desfazer) {
    const msg = db.prepare('SELECT id, contato_id FROM mensagens WHERE id = ?').get(Number(msgId || 0));
    if (!msg) throw Object.assign(new Error('Mensagem não encontrada'), { status: 404 });
    if (desfazer) db.prepare('DELETE FROM pedidos_ignorados WHERE msg_id = ?').run(msg.id);
    else db.prepare('INSERT OR REPLACE INTO pedidos_ignorados (msg_id, contato_id, quem) VALUES (?, ?, ?)').run(msg.id, msg.contato_id, String(quem || '').slice(0, 60));
    proximosCache.em = 0;
    return { ok: true };
  }
  // "vale também": o arquivo novo entra junto no mesmo exame (os dois vão ao grupo e ao CFAZ) e o exame fica conferido
  function juntar(id, msgId, quem) {
    const p = porId(id);
    if (!p) throw Object.assign(new Error('Pedido não encontrado'), { status: 404 });
    criar(p.contato_id, { msg_id: msgId, data_exame: p.data_exame, hora: p.hora, tipo: p.tipo, pet: p.pet, tutor: p.tutor, evento_id: p.evento_id }, quem);
    return conferir(p.id, quem);
  }
  // "substitui": o novo vira o pedido do exame e as marcações antigas são desfeitas
  function substituir(id, msgId, quem) {
    const p = porId(id);
    if (!p) throw Object.assign(new Error('Pedido não encontrado'), { status: 404 });
    const novo = criar(p.contato_id, { msg_id: msgId, data_exame: p.data_exame, hora: p.hora, tipo: p.tipo, pet: p.pet, tutor: p.tutor, evento_id: p.evento_id, obs: p.obs }, quem);
    for (const x of irmaos(p)) if (x.id !== novo.id && x.status !== 'anexado') db.prepare("UPDATE pedidos_exame SET status = 'cancelado' WHERE id = ?").run(x.id);
    proximosCache.em = 0;
    log(`pedido ${p.id} substituído por ${novo.id} (${p.pet} ${p.data_exame})${quem ? ' por ' + quem : ''}`);
    return { ok: true, pedidos: irmaos(p) };
  }
  const quemReq = req => String(req.headers['x-auth-name'] || req.headers['x-auth-user'] || '');
  // Junta a cada mensagem o pedido marcado a partir dela (para a conversa mostrar "✓ Pedido do exame de dd/mm").
  function anexarPedidos(mensagens) {
    if (!mensagens || !mensagens.length) return;
    const ids = mensagens.map(m => m.id);
    const rows = db.prepare(`SELECT id, msg_id, contato_id, data_exame, hora, tipo, status, pet, conferido FROM pedidos_exame WHERE status != 'cancelado' AND msg_id IN (${ids.map(() => '?').join(',')})`).all(...ids);
    const por = {}; for (const r of rows) por[r.msg_id] = r;
    for (const m of mensagens) if (por[m.id]) m.pedido = por[m.id];
    // exames de hoje em diante desta conversa: quantos arquivos cada um tem, aviso de conferir e "outro pedido" sem marcar
    try {
      const cid = (rows[0] || {}).contato_id || (mensagens.find(m => m.contato_id) || {}).contato_id || (db.prepare('SELECT contato_id FROM mensagens WHERE id = ?').get(ids[0]) || {}).contato_id;
      if (!cid) return;
      const futuros = db.prepare(`SELECT ${COLS} FROM pedidos_exame p LEFT JOIN contatos c ON c.id = p.contato_id WHERE p.contato_id = ? AND p.status != 'cancelado' AND p.data_exame >= ? ORDER BY p.data_exame, p.id`).all(cid, hojeSP());
      if (!futuros.length) return;
      const grupos = {}; for (const p of futuros) (grupos[chaveExame(p)] = grupos[chaveExame(p)] || []).push(p);
      for (const k in grupos) {
        const g = grupos[k], al = alertaExame(g);
        for (const p of g) if (por[p.msg_id]) { por[p.msg_id].irmaos = g.length; por[p.msg_id].alerta = al ? al.texto : ''; }
        for (const o of outrosNaConversa(cid, g)) { const m = mensagens.find(x => x.id === o.msg_id); if (m && !m.pedido) m.pedido_outro = { data_exame: g[0].data_exame, hora: g[0].hora, pet: g[0].pet, pedido_id: g[0].id }; }
      }
    } catch (e) { erro('anexarPedidos:', e.message); }
  }
  // Arquivos da conversa que podem ser o pedido (fotos e PDFs dos últimos 120 dias), com a leitura da IA quando houver.
  function arquivosCandidatos(contatoId) {
    const msgs = db.prepare(`SELECT id, direcao, texto, tipo, media_path, created_at FROM mensagens WHERE contato_id = ? AND media_path != '' AND tipo IN ('image','document') AND created_at >= datetime('now','localtime','-120 days') ORDER BY created_at DESC, id DESC LIMIT 40`).all(contatoId)
      .filter(arquivoServeDePedido).slice(0, 16);
    if (!msgs.length) return [];
    const lidos = db.prepare(`SELECT msg_id, tipo, resumo, dados FROM anexos_lidos WHERE msg_id IN (${msgs.map(() => '?').join(',')})`).all(...msgs.map(m => m.id));
    const porMsg = {}; for (const l of lidos) porMsg[l.msg_id] = l;
    const marcados = db.prepare(`SELECT msg_id, id, data_exame FROM pedidos_exame WHERE contato_id = ? AND status != 'cancelado'`).all(contatoId);
    const jaPedido = {}; for (const r of marcados) jaPedido[r.msg_id] = r;
    return msgs.map(m => {
      const l = porMsg[m.id]; let d = {}; try { d = l && l.dados ? JSON.parse(l.dados) : {}; } catch {}
      const nomeDoc = m.tipo === 'document' && m.texto && !m.texto.startsWith('[') ? m.texto : '';
      return {
        msg_id: m.id, direcao: m.direcao, tipo: m.tipo, url: '/media/' + m.media_path, eh_pdf: /\.pdf$/i.test(m.media_path), nome: nomeDoc, created_at: m.created_at,
        leitura: l ? { tipo: l.tipo, resumo: l.resumo || '', pet: String((d.paciente || {}).nome || '').trim(), exames: (Array.isArray(d.exames) ? d.exames : []).map(e => String(e.exame || '').trim()).filter(Boolean) } : null,
        eh_pedido_lido: !!(l && l.tipo === 'pedido_exame'),
        ja_marcado: jaPedido[m.id] ? { id: jaPedido[m.id].id, data_exame: jaPedido[m.id].data_exame } : null,
      };
    });
  }
  // Tipo do exame a partir do que a leitura da IA transcreveu ou do título de uma marcação.
  function tipoDeTexto(t) {
    const s = norm(t);
    const tc = /\b(tc|tomograf\w*|mielo\w*)\b/.test(s), rm = /\b(rm|ressonan\w*)\b/.test(s);
    return tc && rm ? 'TC+RM' : tc ? 'TC' : rm ? 'RM' : '';
  }
  // Sugestão de dia/hora/tipo para o pedido: a marcação do CFAZ mais próxima criada pelo CRM para este contato.
  function sugestaoDoContato(contatoId) {
    const hoje = hojeSP();
    const r = db.prepare(`SELECT evento_id, calendario_id, inicio, titulo FROM agenda_cfaz WHERE contato_id = ? AND substr(inicio,1,10) >= ? ORDER BY inicio LIMIT 6`).all(contatoId, hoje);
    if (!r.length) return null;
    const principal = r.find(x => TIPO_DO_CAL[x.calendario_id]) || r[0];
    const tipos = [...new Set(r.map(x => TIPO_DO_CAL[x.calendario_id]).filter(Boolean))];
    return { evento_id: principal.evento_id, data_exame: String(principal.inicio).slice(0, 10), hora: String(principal.inicio).slice(11, 16), tipo: tipos.join('+') || tipoDeTexto(principal.titulo), titulo: principal.titulo };
  }

  // ─── gravação ──────────────────────────────────────────────────────────────────
  function criar(contatoId, body, quem) {
    const contato = db.prepare('SELECT id, nome, telefone, pet_nome FROM contatos WHERE id = ?').get(contatoId);
    if (!contato) throw Object.assign(new Error('Contato não encontrado'), { status: 404 });
    const msg = db.prepare('SELECT id, contato_id, tipo, media_path, texto FROM mensagens WHERE id = ?').get(Number(body.msg_id || 0));
    if (!msg || msg.contato_id !== contato.id) throw Object.assign(new Error('Escolha o arquivo do pedido nesta conversa.'), { status: 400 });
    if (!arquivoServeDePedido(msg)) throw Object.assign(new Error('O pedido precisa ser uma foto ou um PDF.'), { status: 400 });
    if (!fs.existsSync(path.join(MEDIA_DIR, msg.media_path))) throw Object.assign(new Error('O arquivo desta mensagem não está guardado no CRM.'), { status: 400 });
    const data = String(body.data_exame || '');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(data)) throw Object.assign(new Error('Informe o dia do exame.'), { status: 400 });
    const hora = /^\d{2}:\d{2}$/.test(String(body.hora || '')) ? body.hora : '';
    const ja = db.prepare("SELECT id FROM pedidos_exame WHERE msg_id = ? AND data_exame = ? AND status != 'cancelado'").get(msg.id, data);
    if (ja) return porId(ja.id);
    let eventoId = body.evento_id ? Number(body.evento_id) : null;
    if (!eventoId) {
      const ev = db.prepare('SELECT evento_id FROM agenda_cfaz WHERE contato_id = ? AND substr(inicio,1,10) = ? ORDER BY CASE WHEN calendario_id IN (?, ?) THEN 0 ELSE 1 END, inicio LIMIT 1').get(contato.id, data, CAL_TC, CAL_RM);
      if (ev) eventoId = ev.evento_id;
    }
    const nomeArq = msg.tipo === 'document' && msg.texto && !msg.texto.startsWith('[') ? String(msg.texto).slice(0, 120) : (msg.tipo === 'image' ? 'Foto do pedido' : path.basename(msg.media_path));
    let pet = String(body.pet || contato.pet_nome || '').trim().slice(0, 80), obs = String(body.obs || '').slice(0, 300);
    if (pet && !ehNomeDePet(pet)) { obs = (pet + (obs ? ' · ' + obs : '')).slice(0, 300); pet = ehNomeDePet(contato.pet_nome) ? contato.pet_nome : ''; }
    let tipo = String(body.tipo || '').trim().slice(0, 12);
    if (!tipo) {
      const ag = db.prepare('SELECT calendario_id FROM agenda_cfaz WHERE contato_id = ? AND substr(inicio,1,10) = ?').all(contato.id, data);
      const tcrm = [...new Set(ag.map(a => TIPO_DO_CAL[a.calendario_id]).filter(Boolean))];
      tipo = tcrm.length ? tcrm.join('+') : (ag.length ? 'Outro' : '');   // só tem marcação de outra agenda (US, RX...) = fora do grupo
    }
    const r = db.prepare(`INSERT INTO pedidos_exame (contato_id, msg_id, media_path, nome_arquivo, pet, tutor, telefone, tipo, data_exame, hora, evento_id, obs, criado_por)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(
      contato.id, msg.id, msg.media_path, nomeArq,
      pet, String(body.tutor || contato.nome || '').trim().slice(0, 120), contato.telefone || '',
      tipo, data, hora, eventoId, obs, String(quem || '').slice(0, 60));
    db.prepare("UPDATE pedidos_exame SET conferido = 0 WHERE contato_id = ? AND data_exame = ? AND status != 'cancelado' AND id != ?").run(contato.id, data, r.lastInsertRowid);
    proximosCache.em = 0;
    log(`pedido ${r.lastInsertRowid} marcado: ${body.pet || contato.pet_nome || '?'} ${data} ${hora} ${body.tipo || ''} (contato ${contato.id}, msg ${msg.id})`);
    return porId(r.lastInsertRowid);
  }
  function atualizar(id, body) {
    const p = porId(id);
    if (!p) throw Object.assign(new Error('Pedido não encontrado'), { status: 404 });
    const data = body.data_exame !== undefined ? String(body.data_exame) : p.data_exame;
    if (!/^\d{4}-\d{2}-\d{2}$/.test(data)) throw Object.assign(new Error('Dia do exame inválido.'), { status: 400 });
    const hora = body.hora !== undefined ? (/^\d{2}:\d{2}$/.test(String(body.hora)) ? body.hora : '') : p.hora;
    db.prepare('UPDATE pedidos_exame SET data_exame = ?, hora = ?, tipo = ?, pet = ?, tutor = ?, obs = ? WHERE id = ?').run(
      data, hora, body.tipo !== undefined ? String(body.tipo).slice(0, 12) : p.tipo, body.pet !== undefined ? String(body.pet).slice(0, 80) : p.pet,
      body.tutor !== undefined ? String(body.tutor).slice(0, 120) : p.tutor, body.obs !== undefined ? String(body.obs).slice(0, 300) : p.obs, id);
    // mudou o dia: se ainda não foi anexado, volta a aguardar (o cruzamento acontece no dia novo)
    if (data !== p.data_exame && p.status === 'aguardando') db.prepare("UPDATE pedidos_exame SET enviado_grupo_em = '' WHERE id = ?").run(id);
    proximosCache.em = 0;
    return porId(id);
  }
  function cancelar(id) {
    const p = porId(id);
    if (!p) throw Object.assign(new Error('Pedido não encontrado'), { status: 404 });
    db.prepare("UPDATE pedidos_exame SET status = 'cancelado' WHERE id = ?").run(id);
    proximosCache.em = 0;
    log(`pedido ${id} cancelado (${p.pet} ${p.data_exame})`);
    return { ok: true };
  }

  // ─── próximos dias: agenda do CFAZ (TC e RM) + pedidos marcados ────────────────────
  let proximosCache = { em: 0, dias: 0, lista: null };
  async function proximos(dias) {
    dias = Math.min(60, Math.max(1, Number(dias) || 14));
    if (proximosCache.lista && proximosCache.dias === dias && Date.now() - proximosCache.em < 60 * 1000) return proximosCache.lista;
    const hoje = hojeSP(), ate = hojeSP(dias);
    let eventos = [], avisoAgenda = '';
    try {
      eventos = (await cfazEventos()).filter(e => (e.calendar_id === CAL_TC || e.calendar_id === CAL_RM) && String(e.start_date || '').slice(0, 10) >= hoje && String(e.start_date || '').slice(0, 10) <= ate)
        .map(e => ({ evento_id: e.id, data: String(e.start_date).slice(0, 10), hora: String(e.start_date).slice(11, 16), tipo: TIPO_DO_CAL[e.calendar_id], titulo: String(e.title || '').trim(), descricao: [e.description, e.comment].map(x => String(x || '').trim()).filter(Boolean).join(' · '), telefone: e.phone || '' }));
    } catch (e) { avisoAgenda = 'A agenda do CFAZ não respondeu agora: mostrando só os pedidos marcados no CRM.'; erro('agenda:', e.message); }
    const pedidos = listar(hoje, ate);
    // atrasados: exame já passou e o pedido continua aguardando (a recepção precisa acertar o dia ou anexar)
    const atrasados = listar(hojeSP(-30), hojeSP(-1)).filter(p => p.status === 'aguardando');
    const usados = new Set();
    const ligar = ev => {
      let p = pedidos.find(x => !usados.has(x.id) && x.evento_id && Number(x.evento_id) === Number(ev.evento_id));
      if (!p) {
        const cand = pedidos.filter(x => !usados.has(x.id) && x.data_exame === ev.data && (!x.tipo || !ev.tipo || x.tipo.includes(ev.tipo)));
        const tit = norm(ev.titulo + ' ' + ev.descricao);
        p = cand.find(x => x.pet && tit.includes(norm(x.pet))) || cand.find(x => x.hora && x.hora === ev.hora) || (cand.length === 1 && !cand[0].hora ? cand[0] : null);
        if (!p && cand.length === 1 && ev.telefone && fimTel(ev.telefone) && fimTel(ev.telefone) === fimTel(cand[0].telefone)) p = cand[0];
      }
      if (!p) return null;
      const g = pedidos.filter(x => chaveExame(x) === chaveExame(p));
      for (const x of g) usados.add(x.id);
      return g;
    };
    // marcação sem pedido: acha a conversa pelo telefone da marcação, para a tela abrir direto nela
    const contatoPorTel = tel => { const f = fimTel(tel); if (!f) return null; const c = db.prepare("SELECT id FROM contatos WHERE telefone LIKE ? AND telefone NOT LIKE '%@lid' ORDER BY last_message_at DESC LIMIT 1").get('%' + f); return c ? c.id : null; };
    const porDia = {};
    for (const ev of eventos) { const g = ligar(ev), pedido = g ? g[0] : null; (porDia[ev.data] = porDia[ev.data] || []).push({ ...ev, pedido, pedidos: g || [], alerta: g ? alertaExame(g) : null, contato_id: pedido ? pedido.contato_id : contatoPorTel(ev.telefone) }); }
    const soltos = {}; for (const p of pedidos) if (!usados.has(p.id)) (soltos[chaveExame(p)] = soltos[chaveExame(p)] || []).push(p);
    for (const k in soltos) { const g = soltos[k], p = g[0]; (porDia[p.data_exame] = porDia[p.data_exame] || []).push({ evento_id: p.evento_id || null, data: p.data_exame, hora: p.hora, tipo: p.tipo, titulo: p.tipo || 'Exame', descricao: '', sem_evento: true, pedido: p, pedidos: g, alerta: alertaExame(g), contato_id: p.contato_id }); }
    const lista = Object.keys(porDia).sort().map(d => ({ data: d, rotulo: (d === hoje ? 'Hoje · ' : d === hojeSP(1) ? 'Amanhã · ' : '') + diaSemana(d) + ', ' + ddmm(d), itens: porDia[d].sort((a, b) => String(a.hora).localeCompare(String(b.hora))) }));
    const r = { hoje, ate, dias: lista, atrasados, aviso: avisoAgenda, resumo: { exames: eventos.length, com_pedido: pedidos.filter(p => usados.has(p.id)).length, sem_pedido: eventos.filter(e => !lista.some(d => d.itens.some(i => i.evento_id === e.evento_id && i.pedido))).length, conferir: lista.reduce((n, d) => n + d.itens.filter(i => i.alerta).length, 0) } };
    proximosCache = { em: Date.now(), dias, lista: r };
    return r;
  }

  // ─── CFAZ: pedidos (fichas) do dia e anexo ─────────────────────────────────────────
  async function requestsDoDia(iso) {
    const alvo = isoParaBR(iso);
    const todos = [];
    for (let page = 1; page <= 4; page++) {
      const r = await cfaz('GET', `/api/v1/requests?page=${page}&per_page=100`);
      const L = Array.isArray(r.json) ? r.json : (r.json && (r.json.requests || r.json.data)) || [];
      if (r.status !== 200 || !Array.isArray(L)) throw new Error('o CFAZ não devolveu os pedidos (código ' + r.status + ')');
      let antigo = false;
      for (const q of L) {
        const d = String(q.date || q.created_at || '').slice(0, 10);
        if (d === alvo) todos.push(q);
        else if (d && d < alvo && /^\d{2}\/\d{2}\/\d{4}$/.test(d) && d.split('/').reverse().join('-') < iso) antigo = true;
      }
      if (L.length < 100 || antigo) break;
    }
    return todos.map(q => {
      const p = q.patient_datum || {};
      return { cfaz_id: String(q.id), animal: petDoNomeCfaz(p.name), tutor: String(p.father_name || '').trim(), telefone: String(p.mobile_phone || ''), event_id: q.event_id || null, archives_count: Number(q.archives_count || 0) };
    });
  }
  function pontuar(p, q) {
    let s = 0; const motivos = [];
    if (p.evento_id && q.event_id && Number(p.evento_id) === Number(q.event_id)) { s += 100; motivos.push('marcação'); }
    const pet = norm(p.pet), animal = norm(q.animal);
    if (pet && animal) {
      if (pet === animal) { s += 50; motivos.push('pet'); }
      else if (pet.length >= 3 && (animal.includes(pet) || pet.includes(animal))) { s += 30; motivos.push('pet parecido'); }
    }
    const ft = fimTel(p.telefone), fq = fimTel(q.telefone);
    if (ft && fq && ft === fq) { s += 40; motivos.push('telefone'); }
    const tp = norm(p.tutor), tq = norm(q.tutor);
    if (tp && tq) {
      if (tp === tq) { s += 35; motivos.push('tutor'); }
      else if (primeiroNome(tp) && primeiroNome(tp).length >= 3 && primeiroNome(tp) === primeiroNome(tq)) { s += 15; motivos.push('nome do tutor'); }
    }
    return { pontos: s, motivos };
  }
  // Certeza = marcação do CFAZ igual, ou pet igual mais telefone ou tutor, ou telefone mais tutor completo.
  const temCerteza = (r) => r.pontos >= 100 || (r.motivos.includes('pet') && (r.motivos.includes('telefone') || r.motivos.includes('tutor'))) || (r.motivos.includes('telefone') && r.motivos.includes('tutor'));

  async function arquivosDoRequest(cfazId) {
    const r = await cfaz('GET', `/api/v1/requests/${cfazId}`);
    if (r.status !== 200 || !r.json) throw new Error('o CFAZ não devolveu o pedido ' + cfazId + ' (código ' + r.status + ')');
    const nomeDe = u => { try { const m = String(u || '').match(/response-content-disposition=([^&]+)/); if (!m) return ''; const dec = decodeURIComponent(m[1].replace(/\+/g, ' ')); const s = dec.match(/filename\*=UTF-8''([^;]+)/i); if (s) return decodeURIComponent(s[1]); const pl = dec.match(/filename="?([^";]+)"?/i); return pl ? pl[1] : ''; } catch { return ''; } };
    return (r.json.archives || []).filter(a => a && a.id).map(a => ({ id: a.id, nome: nomeDe(a.download_url) || a.file_name || a.name || '' }));
  }
  // Upload pela API (chave da fila): signed_url já cria o anexo no pedido; PUT do arquivo; PUT no anexo liga o arquivo.
  function cfazReq(method, caminho, corpo, extraHeaders) {
    return new Promise((resolve, reject) => {
      const payload = corpo ? (Buffer.isBuffer(corpo) ? corpo : JSON.stringify(corpo)) : null;
      const headers = Object.assign({ Authorization: 'Bearer ' + ctx.cfazToken(), Accept: 'application/json' }, extraHeaders || {});
      if (payload && !Buffer.isBuffer(corpo)) headers['Content-Type'] = 'application/json';
      if (payload) headers['Content-Length'] = payload.length;
      const req = https.request({ hostname: 'max.cfaz.net', path: caminho, method, headers }, res => {
        let d = ''; res.on('data', c => d += c);
        res.on('end', () => { let j = null; try { j = d ? JSON.parse(d) : null; } catch {} resolve({ status: res.statusCode, json: j, texto: d }); });
      });
      req.on('error', e => reject(new Error('o CFAZ não respondeu: ' + e.message)));
      req.setTimeout(60000, () => { req.destroy(); reject(new Error('o CFAZ demorou mais de 60 s')); });
      if (payload) req.write(payload);
      req.end();
    });
  }
  async function subirArquivo(cfazId, buf, nome, contentType) {
    const checksum = crypto.createHash('md5').update(buf).digest('base64');
    const r1 = await cfazReq('POST', '/api/v1/archives/signed_url', { request_id: +cfazId, file_name: nome, content_type: contentType, file_size: buf.length, checksum });
    if (r1.status < 200 || r1.status >= 300 || !r1.json || !r1.json.signed_url) throw new Error('CFAZ não deu URL de envio (' + r1.status + '): ' + String(r1.texto || '').slice(0, 160));
    const u = new URL(r1.json.signed_url);
    await new Promise((resolve, reject) => {
      const req = https.request({ hostname: u.hostname, path: u.pathname + u.search, method: 'PUT', headers: Object.assign({}, r1.json.headers || {}, { 'Content-Length': buf.length }) }, res => {
        let d = ''; res.on('data', c => d += c);
        res.on('end', () => res.statusCode >= 200 && res.statusCode < 300 ? resolve() : reject(new Error('armazenamento do CFAZ respondeu ' + res.statusCode + ': ' + d.slice(0, 120))));
      });
      req.on('error', reject); req.setTimeout(120000, () => { req.destroy(); reject(new Error('tempo esgotado no envio do arquivo')); });
      req.end(buf);
    });
    const r3 = await cfazReq('PUT', '/api/v1/archives/' + r1.json.id, { archive: { document: r1.json.signed_id } });
    if (r3.status < 200 || r3.status >= 300) throw new Error('CFAZ não confirmou o anexo (' + r3.status + '): ' + String(r3.texto || '').slice(0, 120));
    return String(r1.json.id);
  }
  const anexando = new Set();
  async function anexarNoCfaz(pedidoId, cfazId, origem) {
    const p = porId(pedidoId);
    if (!p) throw Object.assign(new Error('Pedido não encontrado'), { status: 404 });
    if (!/^\d+$/.test(String(cfazId || ''))) throw Object.assign(new Error('Informe o pedido do CFAZ.'), { status: 400 });
    if (p.status === 'anexado') return { ok: true, ja: true, pedido: p };
    if (anexando.has(p.id)) return { ok: false, erro: 'já está anexando' };
    anexando.add(p.id);
    try {
      const outro = db.prepare("SELECT id, pet FROM pedidos_exame WHERE cfaz_request_id = ? AND status = 'anexado' AND id != ? AND NOT (contato_id = ? AND data_exame = ?)").get(String(cfazId), p.id, p.contato_id, p.data_exame);
      if (outro) throw new Error('O pedido ' + cfazId + ' do CFAZ já recebeu o pedido de ' + (outro.pet || '#' + outro.id) + '.');
      const arq = path.join(MEDIA_DIR, p.media_path);
      const buf = fs.readFileSync(arq);
      const grupo = irmaos(p);
      const nomeBase = ('Pedido medico - ' + (p.pet || 'exame') + (grupo.length > 1 ? ' ' + (grupo.findIndex(x => x.id === p.id) + 1) + ' de ' + grupo.length : '')).normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/[^A-Za-z0-9._ -]/g, '_').trim();
      const nome = nomeBase + extDe(p.media_path);
      // já tem um pedido médico nos anexos? então não sobe de novo (foi a recepção, ou outra rodada)
      let existentes = [];
      try { existentes = await arquivosDoRequest(cfazId); } catch (e) { erro('listar anexos:', e.message); }
      const repetido = existentes.find(a => norm(a.nome) === norm(nome)) || (grupo.length === 1 ? existentes.find(a => norm(a.nome).startsWith('pedido medico')) : null);
      let archiveId = repetido ? String(repetido.id) : '';
      if (!repetido) archiveId = await subirArquivo(cfazId, buf, nome, mimeDe(p.media_path));
      db.prepare("UPDATE pedidos_exame SET status = 'anexado', cfaz_request_id = ?, cfaz_archive_id = ?, anexado_em = ?, anexo_erro = '', anexo_origem = ? WHERE id = ?").run(String(cfazId), archiveId, agoraStr(), String(origem || ''), p.id);
      delete candidatosHoje[p.id];
      proximosCache.em = 0;
      log(`pedido ${p.id} (${p.pet}) ${repetido ? 'já estava' : 'anexado'} no CFAZ ${cfazId} (${origem}) arquivo ${archiveId}`);
      return { ok: true, repetido: !!repetido, pedido: porId(p.id) };
    } catch (e) {
      db.prepare('UPDATE pedidos_exame SET anexo_erro = ? WHERE id = ?').run(String(e.message || e).slice(0, 200), p.id);
      erro(`anexar pedido ${p.id} no CFAZ ${cfazId}:`, e.message);
      throw e;
    } finally { anexando.delete(p.id); }
  }

  // Cruzamento do dia: pedidos aguardando de hoje × fichas criadas hoje no CFAZ.
  let candidatosHoje = {};          // pedido_id -> [{cfaz_id, animal, tutor, pontos, motivos}]
  let ultimoCruzamento = { em: 0, erro: '', fichas: 0 };
  let cruzando = false;
  async function cruzarHoje(forcar) {
    if (cruzando) return ultimoCruzamento;
    const hoje = hojeSP();
    const pendentes = db.prepare("SELECT * FROM pedidos_exame WHERE data_exame = ? AND status = 'aguardando' AND tipo != 'Outro'").all(hoje);
    if (!pendentes.length) { candidatosHoje = {}; ultimoCruzamento = { em: Date.now(), erro: '', fichas: 0, pendentes: 0 }; return ultimoCruzamento; }
    const h = agoraHM();
    if (!forcar && (h < '06:30' || h > '20:30')) return ultimoCruzamento;
    cruzando = true;
    try {
      const fichas = await requestsDoDia(hoje);
      const jaUsadas = new Set(db.prepare("SELECT cfaz_request_id FROM pedidos_exame WHERE status = 'anexado' AND data_exame >= ?").all(hojeSP(-3)).map(r => r.cfaz_request_id));
      const novos = {}, feitos = new Set();
      const alertas = {}; for (const p of pendentes) { const k = chaveExame(p); if (!(k in alertas)) { const a = alertaExame(irmaos(p)); alertas[k] = a ? a.texto : ''; } }
      for (const p of pendentes) {
        if (feitos.has(p.id)) continue;
        const conferirTxt = alertas[chaveExame(p)] || '';
        const lista = fichas.filter(q => !jaUsadas.has(q.cfaz_id)).map(q => Object.assign({ cfaz_id: q.cfaz_id, animal: q.animal, tutor: q.tutor }, pontuar(p, q))).filter(r => r.pontos >= 30).sort((a, b) => b.pontos - a.pontos);
        const certos = lista.filter(temCerteza);
        if (!conferirTxt && (certos.length === 1 || (certos.length > 1 && certos[0].pontos > certos[1].pontos))) {
          try {
            await anexarNoCfaz(p.id, certos[0].cfaz_id, 'automático: ' + certos[0].motivos.join(', ')); jaUsadas.add(certos[0].cfaz_id);
            for (const x of pendentes) if (x.id !== p.id && chaveExame(x) === chaveExame(p)) { feitos.add(x.id); try { await anexarNoCfaz(x.id, certos[0].cfaz_id, 'automático: junto com o pedido ' + p.id); } catch (e) {} }
            continue;
          } catch (e) { /* fica como candidato; o erro já foi gravado no pedido */ }
        }
        if (lista.length) novos[p.id] = lista.slice(0, 3).map(c => Object.assign(c, conferirTxt ? { conferir: conferirTxt } : {}));
      }
      candidatosHoje = novos;
      ultimoCruzamento = { em: Date.now(), erro: '', fichas: fichas.length, pendentes: pendentes.length };
    } catch (e) {
      ultimoCruzamento = { em: Date.now(), erro: e.message, fichas: 0, pendentes: pendentes.length };
      erro('cruzamento:', e.message);
    } finally { cruzando = false; }
    return ultimoCruzamento;
  }
  // O que a Fila precisa hoje: pedidos do dia com situação e candidatos (botão "Anexar pedido do CRM" no card).
  function hoje() {
    const h = hojeSP();
    const pedidos = listar(h, h).map(p => Object.assign(p, { candidatos: p.status === 'aguardando' ? (candidatosHoje[p.id] || []) : [] }));
    const grupos = {}; for (const p of pedidos) (grupos[chaveExame(p)] = grupos[chaveExame(p)] || []).push(p);
    for (const k in grupos) { const a = alertaExame(grupos[k]); for (const p of grupos[k]) { p.alerta = a ? a.texto : ''; p.irmaos = grupos[k].map(x => x.id); } }
    return { hoje: h, pedidos, cruzamento: ultimoCruzamento };
  }

  // ─── disparo matinal no grupo (chip XR Staff) ──────────────────────────────────────
  function evo(method, caminho, corpo) {
    return new Promise((resolve) => {
      let u; try { u = new URL(EVO_BASE + caminho); } catch (e) { return resolve({ status: 0, raw: e.message }); }
      const body = corpo ? JSON.stringify(corpo) : null;
      const headers = { apikey: EVO_KEY, 'Content-Type': 'application/json' };
      if (body) headers['Content-Length'] = Buffer.byteLength(body);
      const req = http.request({ hostname: u.hostname, port: Number(u.port || 80), path: u.pathname + u.search, method, headers, timeout: 60000 }, res => {
        let raw = ''; res.on('data', c => raw += c);
        res.on('end', () => { let json = null; try { json = JSON.parse(raw); } catch {} resolve({ status: res.statusCode, json, raw }); });
      });
      req.on('timeout', () => req.destroy(new Error('timeout')));
      req.on('error', e => resolve({ status: 0, json: null, raw: e.message }));
      if (body) req.write(body);
      req.end();
    });
  }
  const okEvo = r => r.status === 200 || r.status === 201;
  const erroEvo = r => `${r.status || 'sem resposta'} ${String(r.raw || '').slice(0, 160)}`;
  async function estadoChip() {
    const r = await evo('GET', `/instance/fetchInstances?instanceName=${chipAtual()}`);
    const inst = Array.isArray(r.json) ? r.json[0] : null;
    if (!inst) return { estado: r.status ? 'inexistente' : 'evolution-fora', numero: '', perfil: '' };
    return { estado: inst.connectionStatus || '?', numero: String(inst.ownerJid || '').split('@')[0], perfil: inst.profileName || '' };
  }
  async function grupos() {
    const r = await evo('GET', `/group/fetchAllGroups/${chipAtual()}?getParticipants=false`);
    if (!Array.isArray(r.json)) throw new Error('não consegui listar os grupos do chip ' + (CHIPS[chipAtual()] || chipAtual()) + ' (está conectado?) ' + (r.status || ''));
    return r.json.map(g => ({ id: g.id, nome: g.subject || g.id, membros: g.size || null })).sort((a, b) => a.nome.localeCompare(b.nome, 'pt-BR'));
  }
  const espera = ms => new Promise(r => setTimeout(r, ms));
  const intervalo = () => 20000 + Math.floor(Math.random() * 25000);   // 20 a 45 s entre envios (regra da casa)
  // Formato da recepção (como ela manda à mão no grupo): "10:00 - Tomografia + Otoendoscopia", uma linha por marcação do paciente no dia.
  const porExtenso = t => String(t || '').replace(/\bTC\b/g, 'Tomografia').replace(/\bRM\b/g, 'Ressonância').replace(/\bUS\b/g, 'Ultrassom').replace(/\s+/g, ' ').trim();
  // 19/12/2026: a recepção usa o campo "pet" do contato como anotação ("VERIFICAR TAXA DE URGENCIA", "Aguardando pre anestésicos")
  // e às vezes escreve "Animal". Isso não é nome: vai para a observação, e o nome vem do contato ou da marcação do CFAZ.
  const ehNomeDePet = n => { n = String(n || '').trim(); return !!n && n.split(/\s+/).length <= 2 && n.length <= 30 && !/aguard|verific|taxa|urg[eê]n|exame|pend|anest|^animal$|^pet$|^paciente$|^cliente$|^tutor/i.test(n); };
  const nomeNaDescricao = d => { const m = String(d || '').trim().match(/^([A-Za-zÀ-ÿ]{2,20})(?:\s*[-·(]|\s*$)/); return m && ehNomeDePet(m[1]) ? m[1] : ''; };
  function nomeDoPet(p, evLive) {
    if (ehNomeDePet(p.pet)) return p.pet;
    const c = db.prepare('SELECT pet_nome FROM contatos WHERE id = ?').get(p.contato_id) || {};
    if (ehNomeDePet(c.pet_nome)) return c.pet_nome;
    const d = evLive ? nomeNaDescricao(evLive.descricao) || nomeNaDescricao(evLive.titulo) : '';
    return d || p.pet || 'paciente';
  }
  function horarios(p, live) {
    let ag = db.prepare('SELECT evento_id, inicio, titulo, calendario_nome FROM agenda_cfaz WHERE contato_id = ? AND substr(inicio,1,10) = ? ORDER BY inicio').all(p.contato_id, p.data_exame);
    // horário e título ao vivo do CFAZ (a marcação pode ter sido mudada depois que o CRM a criou; 19/12 uma RM mudou de 13:00 p/ 12:30)
    if (live && live.size) {
      ag = ag.map(a => { const e = live.get(Number(a.evento_id)); return e ? { ...a, inicio: e.inicio, titulo: e.titulo || a.titulo, mudou: e.inicio !== a.inicio } : a; }).filter(a => !live.has(Number(a.evento_id)) || String(a.inicio).slice(0, 10) === p.data_exame);
      const ep = p.evento_id ? live.get(Number(p.evento_id)) : null;
      if (ep && !ag.some(a => Number(a.evento_id) === Number(p.evento_id)) && String(ep.inicio).slice(0, 10) === p.data_exame) ag.push({ evento_id: p.evento_id, inicio: ep.inicio, titulo: ep.titulo });
      ag.sort((a, b) => String(a.inicio).localeCompare(String(b.inicio)));
    }
    // "TC + ECG" às 09:00 já inclui o "ECG" às 09:00 da agenda dos cardiologistas: não repete
    const unicos = ag.filter((a, i) => !ag.some((b, j) => j !== i && b.inicio === a.inicio && norm(b.titulo) !== norm(a.titulo) && norm(b.titulo).includes(norm(a.titulo))));
    const linhas = unicos.map(a => `${String(a.inicio).slice(11, 16)} - ${porExtenso(a.titulo) || porExtenso(a.calendario_nome) || 'Exame'}`);
    return linhas.length ? linhas : [`${p.hora || '--:--'} - ${porExtenso(p.tipo) || 'Exame'}`];
  }
  function legenda(p, i, n, live) {
    const nome = nomeDoPet(p, p.evento_id && live ? live.get(Number(p.evento_id)) : null);
    const nota = p.pet && nome !== p.pet && !ehNomeDePet(p.pet) && !String(p.obs || '').includes(p.pet) ? p.pet : '';   // a "anotação" que estava no lugar do nome
    return `*${nome}* · ${p.tutor || p.contato_nome || '—'} (${i}/${n})${p._rot ? ' ·' + p._rot.replace(' · ', ' ') : ''}\n` + horarios(p, live).join('\n') +
      `${nota ? '\n' + nota : ''}${p.obs ? '\n' + p.obs : ''}${p._alerta ? '\n⚠️ ' + p._alerta : ''}`;
  }
  let disparando = false;
  async function disparar(opts) {
    opts = opts || {};
    if (disparando) return { ok: false, erro: 'já está enviando' };
    const grupo = cfgGet('grupo_jid', '');
    if (!grupo) return { ok: false, erro: 'Nenhum grupo escolhido (engrenagem da aba Pedidos).' };
    const h = hojeSP();
    const pedidos = listar(h, h);
    let eventos = [];
    try { eventos = ((await proximos(1)).dias.find(d => d.data === h) || { itens: [] }).itens; } catch {}
    const semPedido = eventos.filter(i => !i.pedido && !i.sem_evento);
    if (!pedidos.length && !semPedido.length) { if (!opts.manual) cfgSet('ultimo_disparo_dia', h); return { ok: true, nada: true, mensagem: 'Hoje não há exame de TC/RM na agenda nem pedido marcado.' }; }
    disparando = true;
    const enviados = [], erros = [];
    let live = new Map();
    try { for (const e of await cfazEventos()) live.set(Number(e.id), { inicio: String(e.start_date || '').slice(0, 16).replace('T', ' '), titulo: String(e.title || '').trim(), descricao: [e.description, e.comment].map(x => String(x || '').trim()).filter(Boolean).join(' · ') }); } catch (e) { erro('agenda ao vivo p/ a legenda:', e.message); }
    try {
      for (const p of pedidos) { p._nome = nomeDoPet(p, p.evento_id ? live.get(Number(p.evento_id)) : null); }
      const grupos = []; for (const p of pedidos) { let g = grupos.find(x => chaveExame(x[0]) === chaveExame(p)); if (!g) grupos.push(g = []); g.push(p); }
      const conferir = [];
      for (const g of grupos) { const a = alertaExame(g); for (let i = 0; i < g.length; i++) { g[i]._rot = g.length > 1 ? ` · arquivo ${i + 1} de ${g.length}` : ''; g[i]._alerta = a ? a.texto : ''; } if (a) conferir.push(`• *${g[0]._nome}* (${g[0].hora || '--:--'}): ${a.texto}${g[0].obs ? '\n  _Obs da recepção: ' + g[0].obs + '_' : ''}`); }
      const cab = `📋 *Pedidos dos exames de hoje · ${diaSemana(h)}, ${ddmm(h)}*\n` +
        (grupos.length ? grupos.map((g, i) => `${i + 1}. ${g[0].hora || '--:--'} · *${g[0]._nome}* · ${porExtenso(g[0].tipo) || 'exame'} · ${g[0].tutor || g[0].contato_nome || ''}${g.length > 1 ? ' · ' + g.length + ' arquivos' : ''}`).join('\n') : '_Nenhum pedido marcado no CRM para hoje._') +
        (conferir.length ? `\n\n⚠️ *CONFERIR ANTES DO EXAME* (mais de um pedido do mesmo paciente):\n` + conferir.join('\n') : '') +
        (semPedido.length ? `\n\n⚠️ Na agenda do CFAZ *sem pedido no CRM*:\n` + semPedido.map(i => `• ${i.hora} - ${porExtenso(i.titulo) || i.tipo || ''}${i.descricao ? ' · ' + i.descricao : ''}`).join('\n') : '') +
        `\n\n_(envio automático do CRM; os arquivos vêm a seguir)_`;
      let r = await evo('POST', `/message/sendText/${chipAtual()}`, { number: grupo, text: cab });
      if (!okEvo(r)) throw new Error('o cabeçalho não saiu: ' + erroEvo(r));
      for (let i = 0; i < pedidos.length; i++) {
        const p = pedidos[i];
        await espera(intervalo());
        try {
          const buf = fs.readFileSync(path.join(MEDIA_DIR, p.media_path));
          const ehPdf = p.eh_pdf;
          const nomeArq = ('Pedido - ' + (p._nome || 'exame') + ' - ' + ddmm(h).replace('/', '-')).normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/[^A-Za-z0-9._ -]/g, '_') + extDe(p.media_path);
          const corpo = { number: grupo, mediatype: ehPdf ? 'document' : 'image', mimetype: mimeDe(p.media_path), fileName: nomeArq, caption: legenda(p, i + 1, pedidos.length, live), media: buf.toString('base64') };
          r = await evo('POST', `/message/sendMedia/${chipAtual()}`, corpo);
          if (!okEvo(r)) throw new Error(erroEvo(r));
          db.prepare('UPDATE pedidos_exame SET enviado_grupo_em = ? WHERE id = ?').run(agoraStr(), p.id);
          enviados.push(p._nome || '#' + p.id);
        } catch (e) { erros.push((p.pet || '#' + p.id) + ': ' + e.message); erro(`disparo do pedido ${p.id}:`, e.message); }
      }
      if (!opts.manual) cfgSet('ultimo_disparo_dia', h);
      cfgSet('ultimo_disparo_em', agoraStr());
      cfgSet('ultimo_disparo_resumo', JSON.stringify({ enviados, erros, sem_pedido: semPedido.length }));
      log(`disparo de ${h}: ${enviados.length} arquivo(s) no grupo ${cfgGet('grupo_nome', '') || grupo}${erros.length ? '; erros: ' + erros.join(' | ') : ''}`);
      return { ok: !erros.length, enviados, erros, sem_pedido: semPedido.length };
    } catch (e) {
      erro('disparo:', e.message);
      cfgSet('ultimo_disparo_resumo', JSON.stringify({ enviados, erros: erros.concat([e.message]) }));
      return { ok: false, erro: e.message, enviados, erros };
    } finally { disparando = false; }
  }
  function configAtual() {
    return {
      grupo_jid: cfgGet('grupo_jid', ''), grupo_nome: cfgGet('grupo_nome', ''), hora: cfgGet('hora_disparo', '07:30'), ativo: cfgGet('disparo_ativo', '0') === '1',
      ultimo_disparo_dia: cfgGet('ultimo_disparo_dia', ''), ultimo_disparo_em: cfgGet('ultimo_disparo_em', ''), ultimo_resumo: (() => { try { return JSON.parse(cfgGet('ultimo_disparo_resumo', '') || 'null'); } catch { return null; } })(),
      instancia: chipAtual(), chips: CHIPS, cruzamento: ultimoCruzamento,
    };
  }
  function vigiaDisparo() {
    try {
      if (cfgGet('disparo_ativo', '0') !== '1' || !cfgGet('grupo_jid', '')) return;
      const h = hojeSP();
      if (cfgGet('ultimo_disparo_dia', '') === h) return;
      const alvo = cfgGet('hora_disparo', '07:30'), agora = agoraHM();
      if (agora < alvo || agora > '12:00') return;    // passou do meio-dia sem mandar (CRM fora do ar?) não manda mais: perdeu a hora
      disparar({ manual: false }).catch(e => erro('vigia disparo:', e.message));
    } catch (e) { erro('vigia:', e.message); }
  }

  // ─── rotas ─────────────────────────────────────────────────────────────────────────
  const ehAdmin = req => { const r = req.headers['x-auth-role']; return !r || r === 'admin'; };   // sem cabeçalho (acesso pelo hub) o CRM não distingue perfis
  async function rotas(method, pathname, urlObj, req, res, parseBody, sendJSON) {
    let m;
    if (pathname === '/api/pedidos/proximos' && method === 'GET') return sendJSON(res, 200, await proximos(urlObj.searchParams.get('dias')));
    if (pathname === '/api/pedidos/hoje' && method === 'GET') {
      if (urlObj.searchParams.get('cruzar') === '1') await cruzarHoje(true);
      return sendJSON(res, 200, hoje());
    }
    if (pathname === '/api/pedidos/config' && method === 'GET') {
      const cfg = configAtual();
      try { cfg.chip = await estadoChip(); } catch (e) { cfg.chip = { estado: 'erro', erro: e.message }; }
      return sendJSON(res, 200, cfg);
    }
    if (pathname === '/api/pedidos/config' && method === 'POST') {
      if (!ehAdmin(req)) return sendJSON(res, 403, { error: 'Só o administrador muda o envio ao grupo.' });
      const b = await parseBody(req);
      if (b.grupo_jid !== undefined) { cfgSet('grupo_jid', String(b.grupo_jid || '').trim()); cfgSet('grupo_nome', String(b.grupo_nome || '').trim()); }
      if (b.hora !== undefined) { if (!/^\d{2}:\d{2}$/.test(String(b.hora))) return sendJSON(res, 400, { error: 'Hora inválida.' }); cfgSet('hora_disparo', b.hora); }
      if (b.ativo !== undefined) cfgSet('disparo_ativo', b.ativo ? '1' : '0');
      if (b.instancia !== undefined) { if (!CHIPS[b.instancia]) return sendJSON(res, 400, { error: 'Chip desconhecido.' }); if (b.instancia !== chipAtual()) { cfgSet('grupo_jid', ''); cfgSet('grupo_nome', ''); } cfgSet('instancia', b.instancia); }
      log('config:', JSON.stringify({ chip: chipAtual(), grupo: cfgGet('grupo_nome', ''), hora: cfgGet('hora_disparo', ''), ativo: cfgGet('disparo_ativo', '') }));
      return sendJSON(res, 200, configAtual());
    }
    if (pathname === '/api/pedidos/grupos' && method === 'GET') {
      try { return sendJSON(res, 200, { ok: true, grupos: await grupos() }); } catch (e) { return sendJSON(res, 502, { error: e.message }); }
    }
    if (pathname === '/api/pedidos/disparo' && method === 'POST') {
      if (!ehAdmin(req)) return sendJSON(res, 403, { error: 'Só o administrador dispara.' });
      if (!cfgGet('grupo_jid', '')) return sendJSON(res, 400, { error: 'Escolha o grupo antes.' });
      if (disparando) return sendJSON(res, 409, { error: 'Já há um envio em andamento.' });
      const h = hojeSP(), total = listar(h, h).length;
      // os envios levam 20 a 45 s cada: responde já e manda em segundo plano (o resultado fica em "último envio")
      disparar({ manual: true }).catch(e => erro('disparo manual:', e.message));
      return sendJSON(res, 200, { ok: true, iniciado: true, total });
    }
    if (pathname === '/api/pedidos/cruzar' && method === 'POST') return sendJSON(res, 200, await cruzarHoje(true));
    if ((m = pathname.match(/^\/api\/pedidos\/(\d+)\/arquivo$/)) && method === 'GET') {
      const p = porId(Number(m[1]));
      if (!p) { res.writeHead(404); return res.end('Not found'); }
      const arq = path.join(MEDIA_DIR, p.media_path);
      if (!fs.existsSync(arq)) { res.writeHead(404); return res.end('Arquivo não está no CRM'); }
      res.writeHead(200, { 'Content-Type': mimeDe(p.media_path), 'Cache-Control': 'private, max-age=600', 'Content-Disposition': 'inline; filename="' + encodeURIComponent((p.pet || 'pedido') + extDe(p.media_path)) + '"' });
      return fs.createReadStream(arq).pipe(res);
    }
    if ((m = pathname.match(/^\/api\/pedidos\/(\d+)\/anexar-cfaz$/)) && method === 'POST') {
      const b = await parseBody(req);
      try { return sendJSON(res, 200, await anexarNoCfaz(Number(m[1]), String(b.cfaz_id || ''), b.origem || 'manual')); }
      catch (e) { return sendJSON(res, e.status || 502, { error: e.message }); }
    }
    if ((m = pathname.match(/^\/api\/pedidos\/(\d+)\/conferir$/)) && method === 'POST') {
      const b = await parseBody(req);
      try { return sendJSON(res, 200, conferir(Number(m[1]), quemReq(req), b.obs)); } catch (e) { return sendJSON(res, e.status || 500, { error: e.message }); }
    }
    if ((m = pathname.match(/^\/api\/pedidos\/(\d+)\/(junto|substituir)$/)) && method === 'POST') {
      const b = await parseBody(req);
      try { return sendJSON(res, 200, (m[2] === 'junto' ? juntar : substituir)(Number(m[1]), Number(b.msg_id || 0), quemReq(req))); } catch (e) { return sendJSON(res, e.status || 500, { error: e.message }); }
    }
    if (pathname === '/api/pedidos/ignorar' && method === 'POST') {
      const b = await parseBody(req);
      try { return sendJSON(res, 200, ignorarMsg(b.msg_id, quemReq(req), !!b.desfazer)); } catch (e) { return sendJSON(res, e.status || 500, { error: e.message }); }
    }
    if ((m = pathname.match(/^\/api\/pedidos\/(\d+)$/)) && method === 'PUT') {
      try { return sendJSON(res, 200, atualizar(Number(m[1]), await parseBody(req))); } catch (e) { return sendJSON(res, e.status || 500, { error: e.message }); }
    }
    if ((m = pathname.match(/^\/api\/pedidos\/(\d+)$/)) && method === 'DELETE') {
      try { return sendJSON(res, 200, cancelar(Number(m[1]))); } catch (e) { return sendJSON(res, e.status || 500, { error: e.message }); }
    }
    if ((m = pathname.match(/^\/api\/contato\/(\d+)\/pedidos$/)) && method === 'GET') {
      const lista = doContato(Number(m[1])); const grupos = {}; for (const p of lista) (grupos[chaveExame(p)] = grupos[chaveExame(p)] || []).push(p);
      for (const k in grupos) { const a = alertaExame(grupos[k]); for (const p of grupos[k]) { p.alerta = a ? a.texto : ''; p.irmaos = grupos[k].length; } }
      return sendJSON(res, 200, { pedidos: lista, sugestao: sugestaoDoContato(Number(m[1])) });
    }
    if ((m = pathname.match(/^\/api\/contato\/(\d+)\/pedidos\/arquivos$/)) && method === 'GET') {
      return sendJSON(res, 200, { arquivos: arquivosCandidatos(Number(m[1])), sugestao: sugestaoDoContato(Number(m[1])) });
    }
    if ((m = pathname.match(/^\/api\/contato\/(\d+)\/pedidos$/)) && method === 'POST') {
      const b = await parseBody(req);
      try { return sendJSON(res, 200, criar(Number(m[1]), b, req.headers['x-auth-name'] || req.headers['x-auth-user'] || '')); } catch (e) { return sendJSON(res, e.status || 500, { error: e.message }); }
    }
    return false;
  }

  function iniciar() {
    setInterval(() => cruzarHoje(false).catch(e => erro('cruzar:', e.message)), 2 * 60 * 1000);
    setTimeout(() => cruzarHoje(false).catch(() => {}), 20 * 1000);
    setInterval(vigiaDisparo, 60 * 1000);
    log(`ligado: cruzamento a cada 2 min; disparo ${cfgGet('disparo_ativo', '0') === '1' ? 'às ' + cfgGet('hora_disparo', '07:30') + ' no grupo ' + (cfgGet('grupo_nome', '') || cfgGet('grupo_jid', '')) : 'DESLIGADO (escolher grupo na aba Pedidos)'}`);
  }

  return { rotas, anexarPedidos, iniciar, tipoDeTexto, cruzarHoje, disparar, proximos };
};
