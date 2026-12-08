'use strict';

// ─── Índice de conversas parecidas (memória de exemplos do modo sombra) ────────
// Guarda, a partir do acervo do CRM, os turnos em que a recepção humana respondeu
// (bloco do cliente → bloco da recepção) e, para cada mensagem nova, devolve os
// turnos mais parecidos para o agente copiar o JEITO da recepção (ordem, frases,
// tom). Valores continuam vindo só da base e da tabela.
//
// Abastece sozinho: a cada rodada do sombra, os turnos novos que a recepção
// respondeu entram no índice (abastecer); de madrugada o índice é reconstruído
// do zero (construir), aplicando os filtros de novo.
//
// Arquivo: sombra-indice.json (ao lado deste módulo). Busca: BM25 sobre o texto do
// cliente + 2 mensagens anteriores, com peso maior para turnos recentes e de
// contatos que fecharam exame. Nada aqui chama IA.
//
// CLI (dentro do container xr-apps, na pasta do xr-crm):
//   node indice.js construir            → reconstrói do zero (só leitura do banco)
//   node indice.js abastecer            → acrescenta os turnos das últimas 48 h
//   node indice.js buscar "texto..."    → mostra os 5 mais parecidos
//   node indice.js info                 → tamanho e datas

const fs = require('fs');
const path = require('path');

const ARQ = process.env.SOMBRA_INDICE_ARQ || path.join(__dirname, 'sombra-indice.json');
const REGRAS = {
  desde: '2026-08-01',       // turnos mais antigos que isto não entram (preços e roteiro mudaram)
  maxTurnos: 20000,          // guarda os N mais recentes
  clienteMin: 8,             // letras mínimas no texto do cliente
  realMin: 15,               // letras mínimas na resposta da recepção
  exemplos: 5,               // quantos exemplos vão para o rascunho
  porContato: 1,             // no máximo N exemplos do mesmo contato
  k1: 1.2, b: 0.75,          // BM25
  meiaVidaDias: 120,         // peso de recência: cai pela metade a cada N dias
  bonusFechou: 1.25,         // contato que terminou em exame
};

// Respostas da recepção que contrariam decisão do Thiago não servem de exemplo
const EXCLUIR = [
  { re: /\b12\s*x\b/i, antesDe: '2026-12-01' },      // 12x só em dezembro/2026
  { re: /10\s*%\s*de\s*desconto/i },                 // à vista é 5%
  { re: /R\$\s*315[,.]00/ },                          // sangue antigo (hoje 340)
  { re: /sem\s+(as\s+)?tardes?\s+de\s+ter/i },        // eco tem em todo horário (30/11)
];

const STOP = new Set(('a o os as um uma uns umas de do da dos das em no na nos nas por para com sem sob sobre e ou mas que se ao aos à às ' +
  'eu tu ele ela nós vós eles elas me te lhe nos vos meu minha meus minhas seu sua seus suas este esta isto esse essa isso aquele aquela aquilo ' +
  'é são foi era ser estar está estão tem têm ter há ja já não nao sim ok oi olá ola bom boa dia tarde noite tudo bem obrigado obrigada por favor pfv ' +
  'gostaria queria quero saber poderia pode posso consegue vc vcs você voces vocês aqui ai aí lá la então entao assim também tambem só so muito mais menos ' +
  'qual quais quanto quantos quando onde como porque pq né ne ta tá tô to vou vai vamos pra pro pras pros até ate desde entre').split(/\s+/));

function norm(s) {
  return String(s || '').toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '')
    .replace(/[^a-z0-9\s]/g, ' ').replace(/\s+/g, ' ').trim();
}
// raiz tosca: corta sufixos comuns do português para "agendar/agendamento/agendado" caírem juntos
function raiz(w) {
  if (w.length <= 4) return w;
  let r = w.replace(/(mentos|mento|cao|coes|ando|endo|indo|ados|adas|ado|ada|ava|aria|ara|ar|er|ir|es|s)$/, '');
  if (r.length > 4) r = r.replace(/[aeo]$/, '');   // agenda/agendar/agendamento → agend
  return r;
}
function tokens(s) {
  const out = [];
  for (const w of norm(s).split(' ')) {
    if (!w || STOP.has(w)) continue;
    if (/^\d+$/.test(w) && w.length > 4) continue; // telefones, CPF
    out.push(raiz(w));
  }
  return out;
}

const RE_PRIV = [[/https?:\/\/\S+/g, '[link]'], [/[\w.+-]+@[\w-]+\.[\w.]+/g, '[email]'], [/\b\d{3}\.?\d{3}\.?\d{3}-?\d{2}\b/g, '[cpf]'],
  [/(\+?55\s?)?\(?\d{2}\)?\s?9?\d{4}[-\s.]?\d{4}/g, '[telefone]'], [/\b\d{9,}\b/g, '[numero]']];
const NOME_OK = new Set(['Petlove', 'PetLove', 'Doglife', 'DogLife', 'Catlife', 'CatLife', 'Pedigree', 'Plamevi', 'Google', 'Instagram', 'Pix', 'Luftal', 'Thiago', 'Carlos', 'Marina', 'Rafaela', 'Carol', 'Lucas', 'Narid', 'Lays', 'Malu', 'Celulavet', 'CelulaVet', 'Dom', 'Pedro', 'Belo', 'Horizonte', 'Alto', 'Caiçaras', 'Natal', 'Sábado', 'Sabado', 'Segunda', 'Terça', 'Quarta', 'Quinta', 'Sexta', 'Domingo', 'Raio', 'Ultrassom', 'Tomografia', 'Ressonância', 'Eletro', 'Eco', 'Laudo', 'Exame', 'Painel', 'Perfil', 'Hemograma']);
const NAO_NOME = new Set(['para', 'pela', 'pelo', 'como', 'tudo', 'dona', 'casa', 'novo', 'nova', 'tutor', 'pet', 'vet', 'obrigad', 'obrigada', 'obrigado', 'bom', 'boa', 'sim', 'nao', 'não']);
function anon(texto, c) {
  let t = String(texto || '');
  t = t.replace(/\[documento:[^\]]*\]/g, '[documento]');                      // nome de arquivo costuma trazer nome do animal
  for (const [re, sub] of RE_PRIV) t = t.replace(re, sub);
  t = t.replace(/\b(d[oa])\s+([A-Z\u00C0-\u00DA][a-z\u00E0-\u00FA]{2,})\b/g, (m, a, n) => NOME_OK.has(n) ? m : a + ' [pet]'); // "laudo do Apollo"
  t = t.replace(/(\b(?:bom dia|boa tarde|boa noite|ol[aá]|oi)\s*,\s*)([A-Za-zÀ-ú]+(?:\s+[A-Za-zÀ-ú]+)?)(?=\s*[!.,?]|\s+tudo\b)/gi, (m, a, nome) => a + (NAO_NOME.has(norm(nome).split(' ')[0]) ? nome : '[tutor]')); // "Bom dia, Fulano!"
  for (const [campo, tag] of [['pet_nome', '[pet]'], ['nome', '[tutor]'], ['veterinario', '[vet]']]) {
    for (const w of String((c && c[campo]) || '').split(/[\s/|,()-]+/)) {
      if (w.length >= 3 && !/^[\d.]+$/.test(w) && !STOP.has(norm(w)) && !NAO_NOME.has(norm(w))) t = t.replace(new RegExp('\\b' + w.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '\\b', 'gi'), tag);
    }
  }
  return t;
}

// ─── Construção ────────────────────────────────────────────────────────────────
let _idx = null; // { turnos:[], docs:[tokens[]], df:Map, avg, em, construido }

function turnosDoBanco(db, opts = {}) {
  const sombra = require('./sombra');
  const horas = opts.janelaHoras || 24 * 400;
  const turnos = sombra.acharTurnos(db, opts.agora || new Date(), { janelaHoras: horas });
  const cont = db.prepare('SELECT nome, pet_nome, veterinario, etapa FROM contatos WHERE id = ?');
  const antesDe = db.prepare("SELECT direcao, texto, tipo FROM mensagens WHERE contato_id = ? AND id < ? ORDER BY id DESC LIMIT 2");
  const out = [];
  for (const t of turnos) {
    if (String(t.quando) < REGRAS.desde) continue;
    const c = cont.get(t.contato_id) || {};
    if (c.etapa === 'diversos') continue;
    const cli = t.cliente.replace(/\s+/g, ' ').trim(), real = t.real.trim();
    if (norm(cli).replace(/\s/g, '').length < REGRAS.clienteMin || norm(real).replace(/\s/g, '').length < REGRAS.realMin) continue;
    if (!/[a-zà-ú]{3}/i.test(real.replace(/\[[^\]]*\]/g, ''))) continue; // só marcador de mídia
    if (EXCLUIR.some(x => x.re.test(real) && (!x.antesDe || String(t.quando) < x.antesDe))) continue;
    const antes = antesDe.all(t.contato_id, t.in_ini).reverse()
      .map(m => (m.direcao === 'in' ? 'CLIENTE: ' : 'RECEPÇÃO: ') + anon(sombra.textoMsg(m), c).replace(/\s+/g, ' ').slice(0, 220));
    out.push({ id: t.in_fim, cid: t.contato_id, quando: String(t.quando).slice(0, 16), fechou: ['agendado', 'finalizado', 'resultado'].includes(c.etapa) ? 1 : 0,
      antes, cliente: anon(cli, c).slice(0, 700), real: anon(real, c).slice(0, 1400) });
  }
  out.sort((a, b) => a.id - b.id);
  return out;
}

function montar(turnos) {
  const docs = turnos.map(t => tokens(t.cliente + ' ' + t.antes.filter(a => a.startsWith('CLIENTE')).join(' ')));
  const df = new Map();
  for (const d of docs) for (const w of new Set(d)) df.set(w, (df.get(w) || 0) + 1);
  const avg = docs.reduce((s, d) => s + d.length, 0) / Math.max(1, docs.length);
  return { turnos, docs, df, avg, em: Date.now() };
}

function salvar(idx) {
  const tmp = ARQ + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify({ construido: new Date().toISOString(), turnos: idx.turnos }));
  fs.renameSync(tmp, ARQ);
}
function carregar() {
  if (_idx) return _idx;
  try {
    const j = JSON.parse(fs.readFileSync(ARQ, 'utf8'));
    _idx = montar(j.turnos || []); _idx.construido = j.construido || '';
  } catch (e) { _idx = montar([]); _idx.construido = ''; }
  return _idx;
}

function construir(db) {
  const turnos = turnosDoBanco(db).slice(-REGRAS.maxTurnos);
  _idx = montar(turnos); _idx.construido = new Date().toISOString();
  salvar(_idx);
  return { turnos: turnos.length, de: turnos[0] && turnos[0].quando, ate: turnos.length && turnos[turnos.length - 1].quando };
}

// acrescenta turnos novos (últimas N horas) sem reconstruir; chamado ao fim de cada rodada do sombra
function abastecer(db, opts = {}) {
  const idx = carregar();
  const tem = new Set(idx.turnos.map(t => t.id));
  const novos = turnosDoBanco(db, { janelaHoras: opts.janelaHoras || 48, agora: opts.agora }).filter(t => !tem.has(t.id));
  if (!novos.length) return { novos: 0, total: idx.turnos.length };
  const turnos = idx.turnos.concat(novos).slice(-REGRAS.maxTurnos);
  _idx = montar(turnos); _idx.construido = idx.construido;
  salvar(_idx);
  return { novos: novos.length, total: turnos.length };
}

// ─── Busca ─────────────────────────────────────────────────────────────────────
function buscar(texto, opts = {}) {
  const idx = carregar();
  const q = tokens(texto);
  if (!q.length || !idx.turnos.length) return [];
  const N = idx.docs.length, agora = opts.agora ? new Date(opts.agora).getTime() : Date.now();
  const termos = [...new Set(q)].map(w => ({ w, idf: Math.log(1 + (N - (idx.df.get(w) || 0) + 0.5) / ((idx.df.get(w) || 0) + 0.5)) })).filter(t => idx.df.get(t.w));
  if (!termos.length) return [];
  const pontos = [];
  for (let i = 0; i < N; i++) {
    const d = idx.docs[i]; if (!d.length) continue;
    let s = 0;
    for (const { w, idf } of termos) {
      let tf = 0; for (const x of d) if (x === w) tf++;
      if (!tf) continue;
      s += idf * (tf * (REGRAS.k1 + 1)) / (tf + REGRAS.k1 * (1 - REGRAS.b + REGRAS.b * d.length / idx.avg));
    }
    if (s <= 0) continue;
    const t = idx.turnos[i];
    const dias = Math.max(0, (agora - new Date(t.quando.replace(' ', 'T')).getTime()) / 86400000);
    s *= Math.pow(0.5, dias / REGRAS.meiaVidaDias) * (t.fechou ? REGRAS.bonusFechou : 1);
    pontos.push([s, i]);
  }
  pontos.sort((a, b) => b[0] - a[0]);
  const out = [], porCid = new Map();
  for (const [s, i] of pontos) {
    const t = idx.turnos[i];
    if (opts.excluirContato && t.cid === opts.excluirContato) continue;
    const n = porCid.get(t.cid) || 0; if (n >= REGRAS.porContato) continue;
    porCid.set(t.cid, n + 1);
    out.push({ ...t, pontos: Math.round(s * 100) / 100 });
    if (out.length >= (opts.n || REGRAS.exemplos)) break;
  }
  return out;
}

// bloco pronto para o prompt do rascunho
function exemplosParaPrompt(texto, opts = {}) {
  const ex = buscar(texto, opts);
  if (!ex.length) return '';
  const linhas = ex.map((t, i) => {
    const antes = t.antes.length ? '  (antes) ' + t.antes.join(' | ') + '\n' : '';
    return `--- Exemplo ${i + 1} (${t.quando.slice(0, 10)}${t.fechou ? ', virou exame' : ''}) ---\n${antes}  CLIENTE: ${t.cliente.replace(/\s*\n\s*/g, ' / ')}\n  RECEPÇÃO: ${t.real.replace(/\s*\n\s*/g, ' / ')}`;
  });
  return `=== EXEMPLOS: como a recepção respondeu em conversas parecidas ===\nCopie o JEITO (ordem das perguntas, frases, tamanho, tom). NÃO copie valores, datas, horários nem condições de pagamento dos exemplos: isso vem só da BASE e da TABELA de hoje. Se um exemplo contrariar a BASE, a BASE vence.\n${linhas.join('\n')}`;
}

function info() {
  const idx = carregar();
  const t = idx.turnos;
  return { turnos: t.length, construido: idx.construido, de: t[0] && t[0].quando, ate: t.length ? t[t.length - 1].quando : null, termos: idx.df.size, arquivo: ARQ };
}

module.exports = { REGRAS, EXCLUIR, tokens, norm, anon, turnosDoBanco, construir, abastecer, buscar, exemplosParaPrompt, info, carregar, _reset: () => { _idx = null; }, ARQ };

if (require.main === module) {
  const Database = require('better-sqlite3');
  const cmd = process.argv[2] || 'info';
  const banco = process.env.CRM_DB || path.join(__dirname, 'crm.db');
  if (cmd === 'construir' || cmd === 'abastecer') {
    const db = new Database(banco, { readonly: true });
    const r = cmd === 'construir' ? construir(db) : abastecer(db);
    console.log(`[INDICE] ${cmd}:`, JSON.stringify(r));
  } else if (cmd === 'buscar') {
    const q = process.argv.slice(3).join(' ');
    for (const t of buscar(q)) console.log(`\n[${t.pontos}] ${t.quando}${t.fechou ? ' (virou exame)' : ''}\n  CLIENTE: ${t.cliente.slice(0, 300)}\n  RECEPÇÃO: ${t.real.replace(/\n/g, ' / ').slice(0, 500)}`);
  } else console.log(JSON.stringify(info(), null, 1));
}
