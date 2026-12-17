'use strict';

// ─── Agrupamento automático de segunda (modo sombra) ───────────────────────────
// Toda segunda, depois do resumo semanal, este módulo lê a semana do sombra
// (conversas em que o agente ficou parcial, divergente ou com erro grave), pede à IA
// uma lista CURTA de correções para a base de conhecimento (sombra-base.md) e manda
// ao Thiago no Telegram, cada uma com botões Aprovar / Recusar (bot XR Comercial;
// quem recebe o clique é o xr-radar, que chama POST /api/sombra/proposta aqui).
//
// Nada entra na base sem o clique do Thiago. O que ele aprova é aplicado na hora
// (cópia de segurança da base antes, linha no sombra-ajustes.md). O que ele recusa
// fica registrado para a IA não propor de novo. Nenhum nome de cliente ou animal
// entra nas mensagens.
//
// Uso (dentro do container, pasta do xr-crm):
//   node sombra-propostas.js gerar [--dias 7] [--dry-run] [--sem-enviar]
//   node sombra-propostas.js listar
//   node sombra-propostas.js decidir <id> aprovar|recusar
//   node sombra-propostas.js teste-telegram      → manda 1 proposta de TESTE (não mexe na base)

const fs = require('fs');
const path = require('path');
const sombra = require('./sombra');

const BASE_MD = path.join(__dirname, 'sombra-base.md');
const AJUSTES_MD = path.join(__dirname, 'sombra-ajustes.md');
const RADAR_ENV = path.join(__dirname, '..', 'xr-radar', '.env');
const RADAR_DB = path.join(__dirname, '..', 'xr-radar', 'radar.db');
const KEY_FILE = path.join(__dirname, 'secrets', 'sombra-propostas.key');
const MAX_PROPOSTAS = 8;
const MAX_CASOS = 120;

const p2 = n => String(n).padStart(2, '0');
const sql = d => `${d.getFullYear()}-${p2(d.getMonth() + 1)}-${p2(d.getDate())} ${p2(d.getHours())}:${p2(d.getMinutes())}:${p2(d.getSeconds())}`;
const hojeBR = () => { const d = new Date(); return `${p2(d.getDate())}/${p2(d.getMonth() + 1)}/${d.getFullYear()}`; };
const carimbo = () => { const d = new Date(); return `${d.getFullYear()}${p2(d.getMonth() + 1)}${p2(d.getDate())}-${p2(d.getHours())}${p2(d.getMinutes())}`; };
const corta = (s, n) => { s = String(s || '').replace(/\s*\n\s*/g, ' / ').trim(); return s.length > n ? s.slice(0, n) + '…' : s; };

// ─── Banco ─────────────────────────────────────────────────────────────────────
function init(db) {
  db.exec(`CREATE TABLE IF NOT EXISTS sombra_propostas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    semana_ini TEXT, semana_fim TEXT,
    titulo TEXT, motivo TEXT, casos INTEGER DEFAULT 0, certeza TEXT,
    secao TEXT, texto TEXT, substitui TEXT DEFAULT '',
    status TEXT DEFAULT 'pendente',       -- pendente | aprovada | recusada | erro
    decidido_em TEXT, decidido_por TEXT, aplicado_como TEXT,
    teste INTEGER DEFAULT 0,
    tg_chat INTEGER, tg_msg INTEGER,
    created_at TEXT DEFAULT (datetime('now','localtime'))
  )`);
  try { db.exec("ALTER TABLE sombra_propostas ADD COLUMN origem TEXT DEFAULT 'semana'"); } catch {} // semana | resposta
  // Perguntas que só o Thiago responde: ficam pendentes até ele responder no próprio chat do bot.
  db.exec(`CREATE TABLE IF NOT EXISTS sombra_perguntas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    lote TEXT, numero INTEGER, texto TEXT,
    status TEXT DEFAULT 'pendente',       -- pendente | respondida | descartada
    resposta TEXT, entendido TEXT, respondido_em TEXT, proposta_id INTEGER,
    teste INTEGER DEFAULT 0,
    tg_chat INTEGER, tg_msg INTEGER,
    created_at TEXT DEFAULT (datetime('now','localtime'))
  )`);
}

function perguntasPendentes(db) {
  return db.prepare("SELECT * FROM sombra_perguntas WHERE status = 'pendente' ORDER BY id").all();
}

// ─── Chave compartilhada com o xr-radar (quem recebe o clique) ─────────────────
function chave() {
  try { return fs.readFileSync(KEY_FILE, 'utf8').trim(); } catch { return ''; }
}

// ─── Seções da base ("## Título") ──────────────────────────────────────────────
function secoes(texto) {
  return texto.split('\n').filter(l => /^## /.test(l)).map(l => l.replace(/^## /, '').trim());
}

// ─── Casos da semana que ensinam algo ──────────────────────────────────────────
function casosDaSemana(db, dias) {
  const desde = sql(new Date(Date.now() - dias * 86400000));
  const linhas = db.prepare(`SELECT id, categoria, veredito, erro_grave, humano_necessario, acao, cliente, real, rascunho, explicacao
    FROM sombra_turnos WHERE created_at >= ? AND erro = '' AND (veredito IN ('parcial','divergente') OR erro_grave = 1)
    AND categoria <> 'nao_cliente' ORDER BY erro_grave DESC, id DESC`).all(desde);
  return { desde, linhas: linhas.slice(0, MAX_CASOS), total: linhas.length };
}

function recusadasAntes(db) {
  return db.prepare("SELECT titulo FROM sombra_propostas WHERE status = 'recusada' AND teste = 0 ORDER BY id DESC LIMIT 30").all().map(r => r.titulo);
}

const SYSTEM_PROPOSTAS = `Você revisa, para a direção de uma clínica veterinária de diagnóstico por imagem (XR Diagnóstico Veterinário), a BASE DE CONHECIMENTO que um agente de IA usa para redigir respostas de WhatsApp em modo de TESTE (nada é enviado a clientes). Toda semana o agente é comparado com a recepção humana. Você recebe os casos da semana em que o agente ficou PARCIAL, DIVERGENTE ou com ERRO GRAVE, e propõe correções CURTAS na base para o agente responder como a recepção.

Regras:
- A recepção é a referência. Quando a recepção e a base discordam, proponha a mudança só se vários casos mostrarem o mesmo comportamento da recepção; se for um caso só, não proponha.
- Proponha no máximo ${MAX_PROPOSTAS} correções, as de maior efeito primeiro. Cada uma resolve um grupo de casos. Menos é melhor: 0 propostas é uma resposta válida.
- Cada proposta é UMA linha nova para a base, começando com "- ", no mesmo estilo das linhas que já existem (regra clara, com valores ou textos exatos quando houver). Se a correção substitui uma linha existente, copie essa linha EXATAMENTE em "substitui" (texto idêntico, inteiro); senão, deixe "substitui" vazio e a linha será acrescentada ao fim da seção.
- "secao" tem que ser EXATAMENTE um dos títulos de seção da base (lista abaixo).
- NUNCA proponha algo que contrarie uma linha da base marcada com "(Thiago, dd/mm/aaaa)": essas são decisões da direção, já tomadas; também NÃO faça pergunta sobre o que essas linhas já decidem, mesmo que a recepção tenha feito diferente (nesse caso a recepção é que está fora da regra). NUNCA invente preço, prazo, cobertura ou regra: só use o que os casos (resposta REAL da recepção) e a base mostram.
- O que depende de decisão da direção (preço novo, regra comercial, parceria, exceção) NÃO vira proposta: vai em "perguntas" (no máximo 5, curtas).
- Não proponha de novo o que já foi recusado (lista abaixo). Não proponha sobre agenda do CFAZ, liberação de plano ou PDF de orçamento quando o agente só não enxerga o sistema.
- Nunca escreva nome de pessoa, de animal, telefone ou e-mail.
- "titulo": até 60 caracteres. "motivo": até 200 caracteres, dizendo o que a recepção fez e o agente não. "casos": ids dos casos que a proposta resolve. "certeza": alta | media | baixa.

Saída: APENAS um objeto JSON, sem texto antes ou depois:
{"propostas":[{"titulo":"","secao":"","texto":"- ...","substitui":"","motivo":"","casos":[1,2],"certeza":"alta"}],"perguntas":["..."]}`;

function promptPropostas(baseTexto, casos, recusadas) {
  const lista = casos.map(c => `#${c.id} [${c.categoria} · ${c.veredito}${c.erro_grave ? ' · ERRO GRAVE' : ''} · ação ${c.acao}]\n  CLIENTE: ${corta(c.cliente, 220)}\n  REAL: ${corta(c.real, 320)}\n  RASCUNHO: ${corta(c.rascunho, 260)}\n  JUIZ: ${corta(c.explicacao, 180)}`).join('\n');
  return `=== SEÇÕES DA BASE (use exatamente um destes títulos em "secao") ===\n${secoes(baseTexto).map(s => '- ' + s).join('\n')}\n\n` +
    `=== BASE DE CONHECIMENTO ATUAL ===\n${baseTexto}\n\n` +
    `=== JÁ RECUSADO PELA DIREÇÃO (não propor de novo) ===\n${recusadas.length ? recusadas.map(r => '- ' + r).join('\n') : '(nada)'}\n\n` +
    `=== CASOS DA SEMANA (${casos.length}) ===\n${lista}\n\nDevolva o JSON.`;
}

// ─── Gerar as propostas da semana ──────────────────────────────────────────────
async function gerar(db, opts = {}) {
  const dias = Number(opts.dias) || 7;
  const baseTexto = fs.readFileSync(BASE_MD, 'utf8');
  const { desde, linhas, total } = casosDaSemana(db, dias);
  const out = { desde, casos: total, usados: linhas.length, propostas: [], perguntas: [], descartadas: [] };
  if (!linhas.length) { console.log('[PROPOSTAS] nenhum caso parcial/divergente/grave na janela; nada a propor'); return out; }
  const chamar = opts.chamar || chamarPonte;
  const r = await chamar(promptPropostas(baseTexto, linhas, recusadasAntes(db)), SYSTEM_PROPOSTAS, sombra.REGRAS.modeloJuiz);
  const j = sombra.lerJson(r.texto);
  if (!j || !Array.isArray(j.propostas)) throw new Error('IA não devolveu JSON com propostas: ' + corta(r.texto, 200));
  const titulosSecoes = secoes(baseTexto);
  const vistos = new Set();
  for (const p of j.propostas.slice(0, MAX_PROPOSTAS)) {
    const texto = String(p.texto || '').trim();
    const secao = String(p.secao || '').trim();
    const titulo = corta(p.titulo, 60) || corta(texto, 60);
    let substitui = String(p.substitui || '').trim();
    const motivo = corta(p.motivo, 200);
    const certeza = ['alta', 'media', 'baixa'].includes(p.certeza) ? p.certeza : 'media';
    const casos = Array.isArray(p.casos) ? p.casos.length : 0;
    if (!texto.startsWith('- ') || texto.length < 15) { out.descartadas.push({ titulo, porque: 'texto não é uma linha "- "' }); continue; }
    if (!titulosSecoes.includes(secao)) { out.descartadas.push({ titulo, porque: 'seção desconhecida: ' + secao }); continue; }
    if (baseTexto.includes(texto)) { out.descartadas.push({ titulo, porque: 'linha já existe na base' }); continue; }
    if (vistos.has(texto)) continue; vistos.add(texto);
    if (substitui) {
      const n = baseTexto.split(substitui).length - 1;
      if (n !== 1) substitui = '';                              // não achou a linha exata: vira acréscimo na seção
      else if (/\(Thiago, \d{2}\/\d{2}\/\d{4}\)/.test(substitui)) { out.descartadas.push({ titulo, porque: 'tenta substituir decisão do Thiago' }); continue; }
    }
    out.propostas.push({ titulo, secao, texto, substitui, motivo, certeza, casos });
  }
  out.perguntas = (Array.isArray(j.perguntas) ? j.perguntas : []).slice(0, 5).map(q => corta(q, 200)).filter(Boolean);
  if (opts.dryRun) return out;
  const ins = db.prepare(`INSERT INTO sombra_propostas (semana_ini, semana_fim, titulo, motivo, casos, certeza, secao, texto, substitui) VALUES (?,?,?,?,?,?,?,?,?)`);
  const fim = sql(new Date());
  for (const p of out.propostas) p.id = Number(ins.run(desde, fim, p.titulo, p.motivo, p.casos, p.certeza, p.secao, p.texto, p.substitui).lastInsertRowid);
  if (!opts.semEnviar) await enviar(db, out);
  return out;
}

// ─── Telegram (bot XR Comercial, só para o administrador) ──────────────────────
function telegram() {
  let token = '';
  try { for (const l of fs.readFileSync(RADAR_ENV, 'utf8').split('\n')) if (l.startsWith('TELEGRAM_TOKEN=')) token = l.slice('TELEGRAM_TOKEN='.length).trim().replace(/^["']|["']$/g, ''); } catch {}
  if (!token) throw new Error('TELEGRAM_TOKEN do xr-radar não encontrado');
  const Database = require('better-sqlite3');
  const rdb = new Database(RADAR_DB, { readonly: true });
  const chats = rdb.prepare('SELECT chat_id FROM usuarios WHERE admin = 1').all().map(r => r.chat_id);
  rdb.close();
  if (!chats.length) throw new Error('nenhum administrador no radar.db');
  return { token, chats };
}
async function tg(token, metodo, body) {
  const r = await fetch(`https://api.telegram.org/bot${token}/${metodo}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  const j = await r.json().catch(() => null);
  if (!j || !j.ok) throw new Error(`telegram ${metodo}: ${j && j.description ? j.description : r.status}`);
  return j.result;
}
const fBR = s => { const m = String(s || '').match(/^(\d{4})-(\d{2})-(\d{2})/); return m ? `${m[3]}/${m[2]}` : s; };
function textoProposta(p) {
  const cert = { alta: 'alta', media: 'média', baixa: 'baixa' }[p.certeza] || p.certeza;
  return `#${p.id}${p.teste ? ' · TESTE' : ''} · ${p.titulo}\n\n${p.texto}\n\nPor quê: ${p.motivo}\n${p.casos} caso${p.casos === 1 ? '' : 's'} · certeza ${cert} · seção "${p.secao}"` +
    (p.substitui ? `\n\nSubstitui a linha:\n${corta(p.substitui, 300)}` : '');
}
async function enviar(db, out) {
  const { token, chats } = telegram();
  const upd = db.prepare('UPDATE sombra_propostas SET tg_chat = ?, tg_msg = ? WHERE id = ?');
  for (const chat of chats) {
    const cab = out.propostas.length
      ? `🤖 Sombra — ${out.propostas.length} correç${out.propostas.length === 1 ? 'ão proposta' : 'ões propostas'} para a base (semana de ${fBR(out.desde)} a ${hojeBR().slice(0, 5)}), a partir de ${out.usados} conversas em que o agente ficou diferente da recepção.\n\nToque em Aprovar ou Recusar em cada uma. Só o que você aprovar entra na base, na hora. O resto fica de fora.`
      : `🤖 Sombra — nenhuma correção proposta nesta semana (${out.usados} conversas diferentes da recepção, mas nada que vários casos sustentem).`;
    await tg(token, 'sendMessage', { chat_id: chat, text: cab });
    for (const p of out.propostas) {
      const m = await tg(token, 'sendMessage', { chat_id: chat, text: textoProposta(p), reply_markup: { inline_keyboard: [[
        { text: '✅ Aprovar', callback_data: `sp|${p.id}|a` }, { text: '❌ Recusar', callback_data: `sp|${p.id}|r` }]] } });
      upd.run(chat, m.message_id, p.id);
    }
    if (out.perguntas.length) await enviarPerguntas(db, token, chat, out.perguntas, { lote: out.desde, teste: 0 });
  }
}
const TEXTO_PERGUNTAS = `❓ Só você responde (não viram regra sozinhas):\n`;
const RODAPE_PERGUNTAS = `\n\nResponda aqui mesmo, pelo número (ex.: "1 sim, 2 não, 3 só com pedido"). Eu transformo em regra da base, te mostro como entrou e deixo um botão Desfazer em cada uma.`;
async function enviarPerguntas(db, token, chat, perguntas, { lote, teste }) {
  // descarta pendentes antigas do mesmo tipo: só o lote mais novo fica aberto
  db.prepare("UPDATE sombra_perguntas SET status = 'descartada' WHERE status = 'pendente' AND teste = ?").run(teste ? 1 : 0);
  const m = await tg(token, 'sendMessage', { chat_id: chat, text: (teste ? '🧪 TESTE · ' : '') + TEXTO_PERGUNTAS + perguntas.map((q, i) => `${i + 1}. ${q}`).join('\n') + RODAPE_PERGUNTAS });
  const ins = db.prepare('INSERT INTO sombra_perguntas (lote, numero, texto, teste, tg_chat, tg_msg) VALUES (?,?,?,?,?,?)');
  perguntas.forEach((q, i) => ins.run(lote, i + 1, q, teste ? 1 : 0, chat, m.message_id));
}

// ─── Resposta do Thiago às perguntas (texto livre no chat do bot) ──────────────
const SYSTEM_RESPOSTAS = `Você transforma respostas curtas da direção de uma clínica veterinária (XR Diagnóstico Veterinário) em linhas da BASE DE CONHECIMENTO que um agente de IA usa para redigir respostas de WhatsApp em modo de teste. A direção recebeu PERGUNTAS numeradas e respondeu num texto livre e curto (ex.: "1 sim, 2 não, 3 só com pedido e fala que vamos entrar em contato").

Para CADA pergunta devolva um item com:
- "n": o número da pergunta.
- "decisao": "regra" (a resposta define ou muda uma regra da base), "sem_regra" (respondeu, mas não muda a base: "depois", "tanto faz", já está na base) ou "nao_respondida" (o texto não fala dela).
- "entendido": como você entendeu a resposta, em até 120 caracteres.
- Para "regra": "secao" (EXATAMENTE um dos títulos de seção da base), "texto" (UMA linha nova para a base, começando com "- ", no estilo das linhas existentes, clara e completa, terminando com "(Thiago, DATA)" onde DATA é a data informada) e "substitui" (se a resposta muda uma regra que já existe na base, copie a linha existente EXATAMENTE; senão "").

Regras:
- "sim" = vale o que a pergunta propunha; "não" = o contrário, quando isso faz sentido como regra; na dúvida, "sem_regra".
- "sem_regra" SÓ quando a direção claramente respondeu àquela pergunta. Texto sobre outro assunto (contas, boletos, e-mail, encaminhar algo a alguém, pedido a outra pessoa, conversa solta) NÃO responde a pergunta: use "nao_respondida"; se nenhuma pergunta for respondida, devolva {"nao_e_resposta": true}.
- Não invente nada além do que a resposta diz. Não mude valores nem prazos que a resposta não cite. Se a resposta mandar dizer algo ao cliente (ex.: "fala que vamos entrar em contato"), ponha esse texto na regra.
- Uma regra que contraria uma linha marcada com "(Thiago, dd/mm/aaaa)" só entra com "substitui" apontando essa linha (a direção está mudando a própria decisão).
- Nunca escreva nome de pessoa, de animal, telefone ou e-mail.
- Se o texto NÃO responde às perguntas (é conversa, comando, outro assunto), devolva {"nao_e_resposta": true}.

Saída: APENAS um objeto JSON, sem texto antes ou depois:
{"itens":[{"n":1,"decisao":"regra","entendido":"","secao":"","texto":"- ...","substitui":""}]}`;

function promptRespostas(baseTexto, perguntas, resposta) {
  return `=== SEÇÕES DA BASE (use exatamente um destes títulos em "secao") ===\n${secoes(baseTexto).map(s => '- ' + s).join('\n')}\n\n` +
    `=== BASE DE CONHECIMENTO ATUAL ===\n${baseTexto}\n\n=== DATA ===\n${hojeBR()}\n\n` +
    `=== PERGUNTAS ===\n${perguntas.map(q => `${q.numero}. ${q.texto}`).join('\n')}\n\n=== RESPOSTA DA DIREÇÃO ===\n${corta(resposta, 1500)}\n\nDevolva o JSON.`;
}

async function responder(db, texto, por, opts = {}) {
  const pend = perguntasPendentes(db);
  if (!pend.length) return { ok: false, nada: true };
  const teste = pend.every(q => q.teste);
  const chamar = opts.chamar || chamarPonte;
  const enviarFn = opts.enviarFn || (async (body) => { const { token } = telegram(); return tg(token, 'sendMessage', body); });
  const chat = pend[0].tg_chat;
  const baseTexto = fs.readFileSync(opts.arquivo || BASE_MD, 'utf8');
  const r = await chamar(promptRespostas(baseTexto, pend, texto), SYSTEM_RESPOSTAS, sombra.REGRAS.modeloJuiz);
  const j = sombra.lerJson(r.texto);
  if (!j) throw new Error('IA não devolveu JSON: ' + corta(r.texto, 200));
  if (j.nao_e_resposta || !Array.isArray(j.itens)) {
    await enviarFn({ chat_id: chat, text: `Não entendi isso como resposta às ${pend.length} pergunta${pend.length === 1 ? '' : 's'} pendente${pend.length === 1 ? '' : 's'}. Responda pelo número, ex.: "1 sim, 2 não".` });
    return { ok: true, nao_e_resposta: true };
  }
  // Texto "fraco" (não é reply às perguntas nem começa por número) só vale como resposta se a IA tirar uma REGRA dele.
  // Evita o caso de 17/12/2026: pedido sobre contas no chat errado virou "sem regra" e deu baixa na pergunta pendente.
  const forte = opts.forte !== false;
  if (!forte && !j.itens.some(x => x && x.decisao === 'regra')) {
    await enviarFn({ chat_id: chat, text: `Não entendi isso como resposta às ${pend.length} pergunta${pend.length === 1 ? '' : 's'} pendente${pend.length === 1 ? '' : 's'}:\n${pend.map(q => `${q.numero}. ${corta(q.texto, 120)}`).join('\n')}\n\nSe for resposta, cite a mensagem das perguntas ou comece pelo número, ex.: "1 sim". Nada foi marcado.` });
    return { ok: true, nao_e_resposta: true, fraco: true };
  }
  const titulosSecoes = secoes(baseTexto);
  const agora = sql(new Date());
  const out = { ok: true, teste, regras: [], sem_regra: [], nao_respondidas: [], erros: [] };
  const insP = db.prepare(`INSERT INTO sombra_propostas (semana_ini, semana_fim, titulo, motivo, casos, certeza, secao, texto, substitui, status, decidido_em, decidido_por, aplicado_como, teste, origem) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,'resposta')`);
  const updQ = db.prepare("UPDATE sombra_perguntas SET status = 'respondida', resposta = ?, entendido = ?, respondido_em = ?, proposta_id = ? WHERE id = ?");
  for (const q of pend) {
    const it = j.itens.find(x => Number(x.n) === q.numero);
    if (!it || it.decisao === 'nao_respondida') { out.nao_respondidas.push(q.numero); continue; }
    const entendido = corta(it.entendido, 120);
    if (it.decisao !== 'regra') { updQ.run(texto, entendido, agora, null, q.id); out.sem_regra.push({ n: q.numero, entendido }); continue; }
    const linha = String(it.texto || '').trim();
    const secao = String(it.secao || '').trim();
    let substitui = String(it.substitui || '').trim();
    if (!linha.startsWith('- ') || !titulosSecoes.includes(secao)) { out.erros.push({ n: q.numero, porque: 'linha ou seção inválida' }); continue; }
    if (substitui && baseTexto.split(substitui).length - 1 !== 1) substitui = '';
    const p = { titulo: corta(`Pergunta ${q.numero}: ${entendido}`, 60), motivo: corta(`Resposta do Thiago: ${texto}`, 200), casos: 0, certeza: 'alta', secao, texto: linha, substitui, teste: teste ? 1 : 0 };
    let como = 'teste: base não alterada';
    p.id = Number(insP.run(agora, agora, p.titulo, p.motivo, 0, 'alta', secao, linha, substitui, 'aprovada', agora, por || 'Thiago', como, p.teste).lastInsertRowid);
    try { if (!teste) { como = aplicarNaBase(p, opts.arquivo); db.prepare('UPDATE sombra_propostas SET aplicado_como = ? WHERE id = ?').run(como, p.id); } }
    catch (e) { db.prepare("UPDATE sombra_propostas SET status = 'erro', aplicado_como = ? WHERE id = ?").run('erro: ' + e.message, p.id); out.erros.push({ n: q.numero, porque: e.message }); continue; }
    if (!teste) { try { fs.appendFileSync(opts.ajustes || AJUSTES_MD, `- ${agora.slice(0, 10)}: ${p.titulo} (resposta do Thiago no Telegram à pergunta do agrupamento, #${p.id}; ${como})\n`); } catch {} }
    updQ.run(texto, entendido, agora, p.id, q.id);
    out.regras.push({ n: q.numero, id: p.id, entendido, secao, texto: linha, substitui, como });
    const m = await enviarFn({ chat_id: chat, text: `${teste ? '🧪 TESTE · ' : ''}✅ Pergunta ${q.numero} — entendi: ${entendido}\n\n${teste ? 'Entraria' : 'Entrou'} na base (seção "${secao}"${substitui ? ', no lugar da linha antiga' : ''}):\n${linha}`,
      reply_markup: { inline_keyboard: [[{ text: '↩️ Desfazer', callback_data: `sp|${p.id}|d` }]] } });
    if (m && m.message_id) db.prepare('UPDATE sombra_propostas SET tg_chat = ?, tg_msg = ? WHERE id = ?').run(chat, m.message_id, p.id);
  }
  const resumo = [];
  if (out.sem_regra.length) resumo.push('Anotado, sem regra nova: ' + out.sem_regra.map(x => `${x.n} (${x.entendido})`).join('; '));
  if (out.nao_respondidas.length) resumo.push('Ainda sem resposta: ' + out.nao_respondidas.join(', ') + '. Pode responder depois, pelo número.');
  if (out.erros.length) resumo.push('Não consegui aplicar: ' + out.erros.map(x => `${x.n} (${x.porque})`).join('; ') + '. Me diga no Claude.');
  if (resumo.length) await enviarFn({ chat_id: chat, text: resumo.join('\n') });
  console.log(`[PROPOSTAS] resposta de ${por}: ${out.regras.length} regra(s), ${out.sem_regra.length} sem regra, ${out.nao_respondidas.length} sem resposta${teste ? ' (teste)' : ''}`);
  return out;
}

function desfazerNaBase(p, arquivo = BASE_MD) {
  let texto = fs.readFileSync(arquivo, 'utf8');
  const linhas = texto.split('\n');
  const i = linhas.indexOf(p.texto);
  if (i < 0) return 'a linha já não estava na base';
  fs.copyFileSync(arquivo, `${arquivo}.bak-${carimbo()}-desfaz${p.id}`);
  if (p.substitui && !linhas.includes(p.substitui)) linhas.splice(i, 1, p.substitui);
  else linhas.splice(i, 1);
  fs.writeFileSync(arquivo, linhas.join('\n'));
  return p.substitui ? 'tirou a linha e devolveu a antiga' : 'tirou a linha';
}

// ─── Aplicar na base ───────────────────────────────────────────────────────────
function aplicarNaBase(p, arquivo = BASE_MD) {
  let texto = fs.readFileSync(arquivo, 'utf8');
  if (texto.includes(p.texto)) return 'já estava na base';
  fs.copyFileSync(arquivo, `${arquivo}.bak-${carimbo()}-proposta${p.id}`);
  let como;
  if (p.substitui && texto.split(p.substitui).length - 1 === 1) {
    texto = texto.replace(p.substitui, p.texto);
    como = 'substituiu a linha';
  } else {
    const linhas = texto.split('\n');
    const i = linhas.findIndex(l => l.trim() === `## ${p.secao}`);
    if (i < 0) throw new Error('seção não encontrada na base: ' + p.secao);
    let fim = i + 1;
    while (fim < linhas.length && !/^## /.test(linhas[fim])) fim++;
    let pos = fim;                                          // antes da próxima seção, pulando linhas em branco
    while (pos > i + 1 && linhas[pos - 1].trim() === '') pos--;
    linhas.splice(pos, 0, p.texto);
    texto = linhas.join('\n');
    como = 'acrescentou ao fim da seção';
  }
  fs.writeFileSync(arquivo, texto);
  return como;
}

function decidir(db, id, acao, por, opts = {}) {
  const p = db.prepare('SELECT * FROM sombra_propostas WHERE id = ?').get(Number(id));
  if (!p) return { ok: false, erro: 'proposta não existe' };
  const agora = sql(new Date());
  if (acao === 'desfazer') {
    if (p.status !== 'aprovada') return { ok: true, ja: true, status: p.status, decidido_em: p.decidido_em, teste: !!p.teste };
    let como = 'teste: base não alterada';
    try { if (!p.teste) como = desfazerNaBase(p, opts.arquivo); } catch (e) { return { ok: false, erro: e.message }; }
    db.prepare("UPDATE sombra_propostas SET status = 'desfeita', decidido_em = ?, decidido_por = ?, aplicado_como = ? WHERE id = ?").run(agora, por || '', como, p.id);
    if (!p.teste) { try { fs.appendFileSync(opts.ajustes || AJUSTES_MD, `- ${agora.slice(0, 10)}: DESFEITA #${p.id} (${p.titulo}) por ${por || 'Thiago'} no Telegram; ${como}\n`); } catch {} }
    console.log(`[PROPOSTAS] #${p.id} desfeita por ${por}: ${como}`);
    return { ok: true, status: 'desfeita', como, teste: !!p.teste };
  }
  if (p.status !== 'pendente') return { ok: true, ja: true, status: p.status, decidido_em: p.decidido_em, teste: !!p.teste };
  if (acao === 'recusar') {
    db.prepare("UPDATE sombra_propostas SET status = 'recusada', decidido_em = ?, decidido_por = ? WHERE id = ?").run(agora, por || '', p.id);
    return { ok: true, status: 'recusada', teste: !!p.teste };
  }
  if (acao !== 'aprovar') return { ok: false, erro: 'ação desconhecida' };
  if (p.teste) {
    db.prepare("UPDATE sombra_propostas SET status = 'aprovada', decidido_em = ?, decidido_por = ?, aplicado_como = 'teste: base não alterada' WHERE id = ?").run(agora, por || '', p.id);
    return { ok: true, status: 'aprovada', teste: true, como: 'teste: base não alterada' };
  }
  try {
    const como = aplicarNaBase(p, opts.arquivo);
    db.prepare("UPDATE sombra_propostas SET status = 'aprovada', decidido_em = ?, decidido_por = ?, aplicado_como = ? WHERE id = ?").run(agora, por || '', como, p.id);
    try { fs.appendFileSync(opts.ajustes || AJUSTES_MD, `- ${agora.slice(0, 10)}: ${p.titulo} (proposta #${p.id} do agrupamento automático, aprovada por ${por || 'Thiago'} no Telegram; ${como})\n`); } catch {}
    console.log(`[PROPOSTAS] #${p.id} aprovada por ${por}: ${como}`);
    return { ok: true, status: 'aprovada', como };
  } catch (e) {
    db.prepare("UPDATE sombra_propostas SET status = 'erro', decidido_em = ?, decidido_por = ?, aplicado_como = ? WHERE id = ?").run(agora, por || '', 'erro: ' + e.message, p.id);
    return { ok: false, erro: e.message };
  }
}

function listar(db, n = 30) {
  return db.prepare('SELECT id, status, titulo, secao, casos, certeza, teste, created_at, decidido_em, decidido_por, aplicado_como FROM sombra_propostas ORDER BY id DESC LIMIT ?').all(n);
}

// ─── Ponte ─────────────────────────────────────────────────────────────────────
const BRIDGE_URL = process.env.CLAUDE_BRIDGE_URL || 'http://172.18.0.1:18802/texto';
function tokenPonte() {
  for (const f of [path.join(__dirname, 'secrets', 'claude-bridge.key'), path.join(__dirname, '..', 'xr-claude-bridge', 'claude-bridge.key')]) {
    try { const t = fs.readFileSync(f, 'utf8').trim(); if (t) return t; } catch {}
  }
  return '';
}
async function chamarPonte(prompt, system, model) {
  const tk = tokenPonte();
  if (!tk) throw new Error('token da ponte não encontrado');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 290000);
  try {
    const r = await fetch(BRIDGE_URL, { method: 'POST', headers: { 'content-type': 'application/json', 'x-bridge-token': tk },
      body: JSON.stringify({ prompt, system, model, origem: 'xr-crm-sombra-propostas' }), signal: ctrl.signal });
    const j = await r.json().catch(() => null);
    if (!r.ok || !j || !j.ok) throw new Error('ponte: HTTP ' + r.status + ' ' + String((j && j.error) || '').slice(0, 160));
    return { texto: String(j.result || ''), modelo: j.model || model };
  } finally { clearTimeout(timer); }
}

module.exports = { init, gerar, enviar, decidir, listar, aplicarNaBase, desfazerNaBase, chave, casosDaSemana, promptPropostas, SYSTEM_PROPOSTAS, textoProposta,
  perguntasPendentes, responder, promptRespostas, SYSTEM_RESPOSTAS, enviarPerguntas };

// ─── Linha de comando ──────────────────────────────────────────────────────────
if (require.main === module) {
  (async () => {
    const Database = require('better-sqlite3');
    const arg = process.argv.slice(2);
    const cmd = arg[0];
    const db = new Database(process.env.CRM_DB || path.join(__dirname, 'crm.db'));
    init(db);
    if (cmd === 'gerar') {
      const dias = Number(arg[arg.indexOf('--dias') + 1]) || 7;
      const out = await gerar(db, { dias, dryRun: arg.includes('--dry-run'), semEnviar: arg.includes('--sem-enviar'), chamar: chamarPonte });
      console.log(JSON.stringify(out, null, 1));
    } else if (cmd === 'listar') {
      for (const p of listar(db)) console.log(`#${p.id} ${p.status.padEnd(9)} ${p.teste ? '[teste] ' : ''}${p.titulo} · ${p.secao} · ${p.casos} casos · ${p.certeza}${p.decidido_em ? ' · ' + p.decidido_em + ' ' + (p.decidido_por || '') + ' · ' + (p.aplicado_como || '') : ''}`);
    } else if (cmd === 'decidir') {
      console.log(decidir(db, arg[1], arg[2], 'linha de comando'));
    } else if (cmd === 'perguntas') {
      for (const q of db.prepare('SELECT * FROM sombra_perguntas ORDER BY id DESC LIMIT 20').all()) console.log(`#${q.id} ${q.status.padEnd(10)} ${q.teste ? '[teste] ' : ''}${q.numero}. ${q.texto}${q.resposta ? ' → ' + corta(q.resposta, 80) + ' (' + (q.entendido || '') + ')' : ''}`);
    } else if (cmd === 'responder') {
      console.log(JSON.stringify(await responder(db, arg.slice(1).join(' '), 'linha de comando', { chamar: chamarPonte }), null, 1));
    } else if (cmd === 'teste-perguntas') {
      const { token, chats } = telegram();
      for (const chat of chats) await enviarPerguntas(db, token, chat, [
        'TESTE: podemos dizer ao cliente que o estacionamento é gratuito?',
        'TESTE: o agente pode informar que aceitamos pagamento por Pix?'], { lote: 'teste ' + sql(new Date()), teste: 1 });
      console.log('perguntas de teste enviadas (responda no chat do bot; nada entra na base)');
    } else if (cmd === 'teste-telegram') {
      const ins = db.prepare(`INSERT INTO sombra_propostas (semana_ini, semana_fim, titulo, motivo, casos, certeza, secao, texto, substitui, teste) VALUES (?,?,?,?,?,?,?,?,?,1)`);
      const id = Number(ins.run(sql(new Date()), sql(new Date()), 'Teste dos botões (nada entra na base)', 'Só para conferir o caminho Telegram → Radar → CRM. Aprovar ou recusar aqui não muda nada.', 0, 'alta', 'Outro', '- (linha de teste, não é aplicada)', '').lastInsertRowid);
      const p = db.prepare('SELECT * FROM sombra_propostas WHERE id = ?').get(id);
      const { token, chats } = telegram();
      for (const chat of chats) {
        const m = await tg(token, 'sendMessage', { chat_id: chat, text: `🤖 Sombra — agrupamento automático de segunda LIGADO (30/11/2026). Toda segunda ~8h25 chegam aqui as correções propostas para a base, cada uma com botões.\n\nEsta abaixo é só um TESTE dos botões: toque em qualquer um; nada entra na base.` });
        const m2 = await tg(token, 'sendMessage', { chat_id: chat, text: textoProposta(p), reply_markup: { inline_keyboard: [[
          { text: '✅ Aprovar', callback_data: `sp|${p.id}|a` }, { text: '❌ Recusar', callback_data: `sp|${p.id}|r` }]] } });
        db.prepare('UPDATE sombra_propostas SET tg_chat = ?, tg_msg = ? WHERE id = ?').run(chat, m2.message_id, id);
        void m;
      }
      console.log('teste enviado, proposta #' + id);
    } else {
      console.log('uso: gerar [--dias 7] [--dry-run] [--sem-enviar] | listar | decidir <id> aprovar|recusar|desfazer | perguntas | responder <texto> | teste-telegram | teste-perguntas');
    }
  })().catch(e => { console.error('ERRO', e.message); process.exit(1); });
}
