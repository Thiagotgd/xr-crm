'use strict';
// Testes do índice de conversas parecidas (indice.js). Banco em memória, arquivo de índice temporário.
// Uso: node teste-indice.js (sai 1 se falhar)
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
process.env.SOMBRA_INDICE_ARQ = path.join(os.tmpdir(), 'sombra-indice-teste-' + process.pid + '.json');
const Database = require('better-sqlite3');
const followup = require('./followup');
const sombra = require('./sombra');
const indice = require('./indice');

let falhas = 0; const fila = []; const t = (n, f) => fila.push([n, f]);

function novoBanco() {
  const db = new Database(':memory:');
  db.exec(`
    CREATE TABLE contatos (id INTEGER PRIMARY KEY AUTOINCREMENT, nome TEXT DEFAULT '', telefone TEXT DEFAULT '', pet_nome TEXT DEFAULT '', veterinario TEXT DEFAULT '', etapa TEXT DEFAULT 'novo',
      equipe_xr INTEGER DEFAULT 0, created_at TEXT DEFAULT (datetime('now','localtime')), updated_at TEXT DEFAULT (datetime('now','localtime')), orcamento_enviado_at TEXT DEFAULT '');
    CREATE TABLE mensagens (id INTEGER PRIMARY KEY AUTOINCREMENT, contato_id INTEGER, direcao TEXT, texto TEXT, tipo TEXT DEFAULT 'text', created_at TEXT);
    CREATE TABLE etapa_historico (id INTEGER PRIMARY KEY AUTOINCREMENT, contato_id INTEGER, etapa_de TEXT, etapa_para TEXT, created_at TEXT DEFAULT (datetime('now','localtime')));
  `);
  followup.initFollowup(db); sombra.init(db);
  return db;
}
const AGORA = new Date('2026-12-08T16:00:00');
const contato = (db, o = {}) => db.prepare("INSERT INTO contatos (nome, telefone, pet_nome, etapa) VALUES (?,?,?,?)").run(o.nome || 'Ana', o.tel || '5531988887777', o.pet || '', o.etapa || 'novo').lastInsertRowid;
const msg = (db, id, dir, texto, quando) => db.prepare("INSERT INTO mensagens (contato_id, direcao, texto, created_at) VALUES (?,?,?,?)").run(id, dir, texto, quando).lastInsertRowid;
const limpar = () => { try { fs.unlinkSync(process.env.SOMBRA_INDICE_ARQ); } catch {} indice._reset(); };

t('tokens: tira acento, pontuação, palavras vazias e junta agendar/agendamento', () => {
  const a = indice.tokens('Olá, bom dia! Gostaria de AGENDAR uma tomografia.');
  const b = indice.tokens('agendamento da tomografia');
  assert.ok(a.some(x => b.includes(x) && x.startsWith('tomograf')), JSON.stringify([a, b]));
  assert.ok(a.includes('agend') && b.includes('agend'));
  assert.ok(!a.includes('ola') && !a.includes('bom'));
  assert.ok(!indice.tokens('meu cpf 12345678901').includes('12345678901'));
});
t('anon: troca nome do tutor e do pet, telefone e cpf', () => {
  const s = indice.anon('Oi, sou a Carla, a Luna tem 8 anos. Meu tel 31 98888-7777, cpf 123.456.789-00', { nome: 'Carla', pet_nome: 'Luna' });
  assert.ok(!s.includes('Carla') && !s.includes('Luna') && !s.includes('98888') && !s.includes('123.456'), s);
});
t('construir: guarda turnos da recepção, exclui diversos, curtos e respostas contra a regra (12x antes de dezembro)', () => {
  limpar();
  const db = novoBanco();
  const a = contato(db, { etapa: 'finalizado' });
  msg(db, a, 'in', 'Qual o valor do ultrassom abdominal?', '2026-10-01 09:00:00'); msg(db, a, 'out', 'Bom dia! Ultrassom Abdominal - R$ 180,00. Gostaria de agendar?', '2026-10-01 09:03:00');
  const b = contato(db, { etapa: 'diversos' });
  msg(db, b, 'in', 'Qual o valor do ultrassom?', '2026-10-02 09:00:00'); msg(db, b, 'out', 'Bom dia! Ultrassom Abdominal - R$ 180,00. Gostaria de agendar?', '2026-10-02 09:03:00');
  const c = contato(db, { etapa: 'orcamento' });
  msg(db, c, 'in', 'Parcela em quantas vezes?', '2026-10-03 09:00:00'); msg(db, c, 'out', 'Este mês conseguimos parcelar em até 12x sem juros', '2026-10-03 09:03:00');
  const d = contato(db, { etapa: 'orcamento' });
  msg(db, d, 'in', 'Parcela em quantas vezes?', '2026-12-03 09:00:00'); msg(db, d, 'out', 'Este mês conseguimos parcelar em até 12x sem juros', '2026-12-03 09:03:00');
  const e = contato(db);
  msg(db, e, 'in', 'oi', '2026-10-04 09:00:00'); msg(db, e, 'out', 'Boa tarde! Tudo bem?', '2026-10-04 09:03:00');
  const r = indice.construir(db);
  assert.strictEqual(r.turnos, 2, JSON.stringify(indice.carregar().turnos));
  const ids = indice.carregar().turnos.map(x => x.cid);
  assert.ok(ids.includes(a) && ids.includes(d) && !ids.includes(b) && !ids.includes(c) && !ids.includes(e));
});
t('buscar: acha o parecido, exclui o próprio contato e devolve bloco pronto para o prompt', () => {
  limpar();
  const db = novoBanco();
  const a = contato(db, { etapa: 'finalizado', nome: 'Carla', pet: 'Luna' });
  msg(db, a, 'in', 'Quanto custa a tomografia de crânio da Luna?', '2026-11-01 09:00:00'); msg(db, a, 'out', 'Boa tarde! Para a tomografia precisamos do pedido do veterinário. Me envia uma foto do pedido, por favor', '2026-11-01 09:03:00');
  const b = contato(db);
  msg(db, b, 'in', 'Vocês fazem raio-x de tórax? Qual o valor?', '2026-11-02 09:00:00'); msg(db, b, 'out', 'Fazemos sim! Quantas projeções o veterinário pediu?', '2026-11-02 09:03:00');
  const c = contato(db);
  msg(db, c, 'in', 'Tem horário para ultrassom amanhã?', '2026-11-03 09:00:00'); msg(db, c, 'out', 'Amanhã seria viável às 10h. Gostaria de agendar?', '2026-11-03 09:03:00');
  indice.construir(db);
  const r = indice.buscar('qual o preço da tomografia?', { agora: AGORA });
  assert.ok(r.length >= 1 && r[0].cid === a, JSON.stringify(r));
  assert.ok(!r[0].cliente.includes('Luna') && r[0].cliente.includes('[pet]'), r[0].cliente);
  assert.ok(indice.buscar('qual o preço da tomografia?', { agora: AGORA, excluirContato: a }).every(x => x.cid !== a));
  const bloco = indice.exemplosParaPrompt('tomografia valor', { agora: AGORA });
  assert.ok(bloco.includes('EXEMPLOS') && bloco.includes('RECEPÇÃO: Boa tarde! Para a tomografia') && bloco.includes('virou exame'));
  assert.strictEqual(indice.buscar('xyzqwerty', { agora: AGORA }).length, 0);
});
t('abastecer: acrescenta só os turnos novos e não repete', () => {
  limpar();
  const db = novoBanco();
  const a = contato(db);
  msg(db, a, 'in', 'Qual o valor do eletrocardiograma?', '2026-12-07 09:00:00'); msg(db, a, 'out', 'Eletrocardiograma - R$ 130,00', '2026-12-07 09:03:00');
  indice.construir(db);
  assert.strictEqual(indice.info().turnos, 1);
  const b = contato(db);
  msg(db, b, 'in', 'Qual o valor do ecocardiograma?', '2026-12-08 10:00:00'); msg(db, b, 'out', 'Ecocardiograma - R$ 250,00', '2026-12-08 10:03:00');
  assert.deepStrictEqual(indice.abastecer(db, { agora: AGORA }), { novos: 1, total: 2 });
  assert.deepStrictEqual(indice.abastecer(db, { agora: AGORA }), { novos: 0, total: 2 });
  indice._reset();
  assert.strictEqual(indice.info().turnos, 2, 'ficou gravado no arquivo');
});
t('prompt do rascunho traz os exemplos de OUTROS contatos e nunca a resposta real do turno', () => {
  limpar();
  const db = novoBanco();
  const a = contato(db, { etapa: 'finalizado' });
  msg(db, a, 'in', 'Qual o valor do ultrassom?', '2026-11-20 09:00:00'); msg(db, a, 'out', 'EXEMPLO-DE-OUTRO Ultrassom Abdominal - R$ 180,00', '2026-11-20 09:03:00');
  const b = contato(db);
  msg(db, b, 'in', 'Qual o valor do ultrassom abdominal?', '2026-12-08 09:00:00'); msg(db, b, 'out', 'RESPOSTA-SECRETA', '2026-12-08 09:02:00');
  indice.construir(db);
  const turno = sombra.acharTurnos(db, AGORA).find(x => x.contato_id === b);
  const p = sombra.promptRascunho(db, turno);
  assert.ok(p.includes('EXEMPLO-DE-OUTRO') && p.includes('=== EXEMPLOS'), 'exemplo de outro contato entra');
  assert.ok(!p.includes('RESPOSTA-SECRETA'));
  assert.ok(p.indexOf('=== EXEMPLOS') < p.indexOf('=== AGORA'), 'exemplos antes da conversa');
});

(async () => {
  for (const [nome, fn] of fila) {
    try { await fn(); console.log('  ok  ', nome); } catch (e) { falhas++; console.log('  FALHA', nome, '→', e.message); }
  }
  limpar();
  console.log(falhas ? `\n${falhas} FALHA(S)` : '\ntudo ok');
  process.exit(falhas ? 1 : 0);
})();
