'use strict';
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const Database = require('better-sqlite3');
const path = require('path');
const { generateGame, analyzeRound } = require('./scenarios');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });
app.use(express.json());

const db = new Database(path.join(__dirname, 'nego.db'));
db.exec(`
  CREATE TABLE IF NOT EXISTS games (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id TEXT, scenario_title TEXT,
    deal_made INTEGER, final_price REAL, currency TEXT,
    exporter_name TEXT, importer_name TEXT,
    exporter_grade TEXT, importer_grade TEXT,
    rounds_played INTEGER,
    created_at INTEGER DEFAULT (strftime('%s','now'))
  );
`);

// roomId → Room
const rooms = new Map();

function makeRoom(id) {
  const { scenario, rounds, event } = generateGame();
  return {
    id, scenario, rounds, event,
    players: { exporter: null, importer: null },
    state: {
      roundIndex: 0,
      msgs: {},        // roundId → { exporter: text, importer: text }
      results: [],     // array of round analysis results
      agreedTerms: {}, // накопленные договорённости
      progress: 0,     // 0–100 general progress
      dealMade: null,
      gameOver: false,
      lastPrices: {},  // roundId → { e, i }
    },
    chat: [],
    status: 'waiting',
  };
}

function sys(room, id, text) {
  const m = { from: 'Система', text, sys: true, ts: Date.now() };
  room.chat.push(m);
  io.to(id).emit('s:chat', m);
}

function playerList(room) {
  return {
    exporter: room.players.exporter ? { name: room.players.exporter.name, ready: room.players.exporter.ready } : null,
    importer: room.players.importer ? { name: room.players.importer.name, ready: room.players.importer.ready } : null,
  };
}

// Public scenario info (no secrets)
function publicScenario(sc) {
  return {
    id: sc.id, icon: sc.icon, title: sc.title,
    goods: sc.goods, hsCode: sc.hsCode,
    currency: sc.currency, baseQty: sc.baseQty, basePrice: sc.basePrice,
    exporterCountry: sc.exporterCountry, importerCountry: sc.importerCountry,
    context: sc.context,
  };
}

io.on('connection', sock => {

  sock.on('room:create', ({ playerName }) => {
    if (!playerName?.trim()) { sock.emit('s:err', { msg: 'Введите имя' }); return; }
    const id = Math.random().toString(36).slice(2, 8).toUpperCase();
    const room = makeRoom(id);
    room.players.exporter = { socketId: sock.id, name: playerName.trim(), ready: false };
    rooms.set(id, room);
    sock.join(id); sock.data = { roomId: id, role: 'exporter', name: playerName.trim() };
    sock.emit('s:created', {
      roomId: id, role: 'exporter',
      scenario: publicScenario(room.scenario),
      mySecret: room.scenario.exporter,
      players: playerList(room),
      totalRounds: room.rounds.length,
    });
  });

  sock.on('room:join', ({ roomId, playerName }) => {
    const id = (roomId || '').toUpperCase().trim();
    if (!rooms.has(id)) { sock.emit('s:err', { msg: 'Комната не найдена' }); return; }
    if (!playerName?.trim()) { sock.emit('s:err', { msg: 'Введите имя' }); return; }
    const room = rooms.get(id);
    if (room.status !== 'waiting') { sock.emit('s:err', { msg: 'Игра уже началась' }); return; }
    if (room.players.importer) { sock.emit('s:err', { msg: 'Место импортёра занято' }); return; }

    room.players.importer = { socketId: sock.id, name: playerName.trim(), ready: false };
    sock.join(id); sock.data = { roomId: id, role: 'importer', name: playerName.trim() };

    sock.emit('s:joined', {
      roomId: id, role: 'importer',
      scenario: publicScenario(room.scenario),
      mySecret: room.scenario.importer,
      players: playerList(room),
      totalRounds: room.rounds.length,
    });
    io.to(id).emit('s:players', { players: playerList(room) });
    sys(room, id, `${playerName.trim()} присоединился как Импортёр 📦`);
  });

  sock.on('room:ready', () => {
    const { roomId: id, role } = sock.data || {};
    if (!id || !rooms.has(id)) return;
    const room = rooms.get(id);
    if (room.players[role]) room.players[role].ready = true;
    io.to(id).emit('s:players', { players: playerList(room) });

    if (room.players.exporter?.ready && room.players.importer?.ready && room.status === 'waiting') {
      room.status = 'briefing';
      io.to(id).emit('s:briefing', {
        scenario: publicScenario(room.scenario),
        players: playerList(room),
        totalRounds: room.rounds.length,
      });
    }
  });

  sock.on('game:start', () => {
    const { roomId: id } = sock.data || {};
    if (!id || !rooms.has(id)) return;
    const room = rooms.get(id);
    if (room.status !== 'briefing') return;
    room.status = 'playing';
    sendRound(room, id);
  });

  // Player submits their negotiation message for a round
  sock.on('game:message', ({ text }) => {
    const { roomId: id, role } = sock.data || {};
    if (!id || !rooms.has(id)) return;
    const room = rooms.get(id);
    if (room.status !== 'playing' || room.state.gameOver) return;

    const round = room.rounds[room.state.roundIndex];
    if (!round) return;
    const cleanText = String(text).trim().slice(0, 1000);
    if (!cleanText) return;

    if (!room.state.msgs[round.id]) room.state.msgs[round.id] = {};

    // Don't allow resubmission
    if (room.state.msgs[round.id][role]) {
      sock.emit('s:err', { msg: 'Вы уже отправили позицию в этом раунде' });
      return;
    }

    room.state.msgs[round.id][role] = cleanText;

    // Notify room (but don't reveal the text yet)
    io.to(id).emit('s:submitted', { role, roundId: round.id });
    sys(room, id, `${role === 'exporter' ? '🏭 Экспортёр' : '📦 Импортёр'} отправил позицию`);

    // If both submitted → analyze
    const msgs = room.state.msgs[round.id];
    if (msgs.exporter && msgs.importer) {
      resolveRound(room, id, round, msgs);
    }
  });

  // Document submission (round 12)
  sock.on('game:doc', ({ type, data }) => {
    const { roomId: id, role } = sock.data || {};
    if (!id || !rooms.has(id)) return;
    const room = rooms.get(id);
    if (!room.state.agreedTerms.docs) room.state.agreedTerms.docs = {};
    room.state.agreedTerms.docs[type] = data;
    io.to(id).emit('s:doc-saved', { type, role, by: sock.data.name });
  });

  sock.on('chat:send', ({ text }) => {
    const { roomId: id, name, role } = sock.data || {};
    if (!id) return;
    const msg = { from: name, role, roleLabel: role === 'exporter' ? '🏭 Экспортёр' : '📦 Импортёр', text: String(text).slice(0, 500), ts: Date.now() };
    rooms.get(id)?.chat.push(msg);
    io.to(id).emit('s:chat', msg);
  });

  sock.on('disconnect', () => {
    const { roomId: id, name, role } = sock.data || {};
    if (!id || !rooms.has(id)) return;
    sys(rooms.get(id), id, `${name} (${role === 'exporter' ? 'Экспортёр' : 'Импортёр'}) отключился`);
  });
});

function sendRound(room, id) {
  const ri = room.state.roundIndex;
  const round = room.rounds[ri];
  if (!round) return;

  const base = {
    roundIndex: ri, totalRounds: room.rounds.length,
    round: {
      id: round.id, round: round.round, title: round.title,
      topic: round.topic, isJoint: round.joint,
      isDocRound: round.isDocRound, isFinal: !!round.isFinal,
      description: round.eventText || '',
    },
    progress: room.state.progress,
    agreedTerms: room.state.agreedTerms,
    results: room.state.results.slice(-3), // last 3 for context
  };

  // Send role-specific instruction + secret reminder to each player
  ['exporter', 'importer'].forEach(role => {
    const p = room.players[role];
    if (!p) return;
    io.to(p.socketId).emit('s:round', {
      ...base,
      myRole: role,
      instruction: role === 'exporter' ? round.instruction_exporter : round.instruction_importer,
      mySecret: role === 'exporter' ? room.scenario.exporter : room.scenario.importer,
      submitted: false,
    });
  });
}

function resolveRound(room, id, round, msgs) {
  // Analyze both messages
  const analysis = analyzeRound({
    round, scenario: room.scenario,
    exporterMsg: msgs.exporter, importerMsg: msgs.importer,
    state: room.state.agreedTerms,
  });

  // Update progress
  if (analysis.progress !== undefined) room.state.progress = analysis.progress;

  // Record result
  const result = {
    roundIndex: room.state.roundIndex,
    roundId: round.id, roundTitle: round.title, topic: round.topic,
    exporterMsg: msgs.exporter,
    importerMsg: msgs.importer,
    summary: analysis.summary,
    tip: analysis.tip,
    tone: analysis.tone,
    progress: analysis.progress,
    priceProgress: analysis.priceProgress,
    crisis: analysis.crisis,
    dealMade: analysis.dealMade,
    dealFailed: analysis.dealFailed,
  };
  room.state.results.push(result);

  // Broadcast full result — now reveal both messages
  io.to(id).emit('s:round-result', result);

  if (analysis.isFinal || analysis.dealMade || analysis.dealFailed) {
    endGame(room, id, analysis);
    return;
  }

  // Advance
  room.state.roundIndex += 1;
  if (room.state.roundIndex >= room.rounds.length) {
    endGame(room, id, { dealMade: false, dealFailed: true, summary: 'Все раунды исчерпаны без финального решения.' });
    return;
  }

  setTimeout(() => sendRound(room, id), 400);
}

function endGame(room, id, analysis) {
  room.status = 'done';
  room.state.gameOver = true;
  room.state.dealMade = analysis.dealMade;

  const sc = room.scenario;
  const sym = sc.currency === 'RUB' ? '₽' : sc.currency === 'USD' ? '$' : '€';
  const f = n => sym + Math.abs(Math.round(n)).toLocaleString('ru');

  // Estimate final price from last price exchange
  const lastResult = room.state.results.slice().reverse().find(r => r.priceProgress);
  const fp = lastResult?.priceProgress?.zopaExists
    ? Math.round((lastResult.priceProgress.ePrice + lastResult.priceProgress.iPrice) / 2)
    : lastResult?.priceProgress
      ? Math.round((lastResult.priceProgress.ePrice + lastResult.priceProgress.iPrice) / 2)
      : sc.basePrice;
  const qty = room.state.agreedTerms.quantity || sc.baseQty;

  // Save to DB
  try {
    const eGrade = analysis.dealMade ? (fp >= sc.exporter.minPrice + (sc.exporter.minPrice - sc.exporter.cost) * 0.3 ? 'A' : fp >= sc.exporter.minPrice ? 'B' : 'C') : 'D';
    const iGrade = analysis.dealMade ? (fp <= sc.importer.maxPrice - (sc.importer.batnaPrice - sc.importer.maxPrice + sc.importer.maxPrice) * 0.1 ? 'A' : fp <= sc.importer.maxPrice ? 'B' : 'C') : 'D';
    db.prepare(`INSERT INTO games (room_id,scenario_title,deal_made,final_price,currency,exporter_name,importer_name,exporter_grade,importer_grade,rounds_played)
      VALUES (?,?,?,?,?,?,?,?,?,?)`)
      .run(id, sc.title, analysis.dealMade ? 1 : 0, fp, sc.currency,
        room.players.exporter?.name, room.players.importer?.name,
        eGrade, iGrade, room.state.results.length);
  } catch (e) { console.error('DB:', e.message); }

  // Send personalized game-over to each player (reveal opponent's secret!)
  ['exporter', 'importer'].forEach(role => {
    const p = room.players[role];
    if (!p) return;
    const mySec = role === 'exporter' ? sc.exporter : sc.importer;
    const oppSec = role === 'exporter' ? sc.importer : sc.exporter;
    const myMin = role === 'exporter' ? sc.exporter.minPrice : null;
    const myMax = role === 'importer' ? sc.importer.maxPrice : null;

    // Calculate outcome vs BATNA
    let outcome = '';
    if (analysis.dealMade) {
      if (role === 'exporter') {
        const profit = (fp - sc.exporter.cost) * qty;
        const batnaProfit = (sc.exporter.batnaPrice - sc.exporter.cost) * qty;
        const surplus = profit - batnaProfit;
        outcome = surplus > 0
          ? `✅ Сделка лучше вашей BATNA на ${f(surplus)}! Хорошая работа.`
          : `⚠️ Сделка хуже вашей BATNA на ${f(Math.abs(surplus))}. BATNA была бы выгоднее.`;
      } else {
        const saving = (sc.importer.maxPrice - fp) * qty;
        const batnaSaving = (sc.importer.maxPrice - sc.importer.batnaPrice) * qty;
        const surplus = saving - batnaSaving;
        outcome = surplus > 0
          ? `✅ Сделка лучше вашей BATNA на ${f(surplus)}! Вы сэкономили относительно альтернативы.`
          : `⚠️ Сделка хуже вашей BATNA на ${f(Math.abs(surplus))}. BATNA была бы выгоднее.`;
      }
    } else {
      outcome = `Переговоры завершены без сделки. Обе стороны возвращаются к своим BATNA.`;
    }

    io.to(p.socketId).emit('s:game-over', {
      dealMade: analysis.dealMade,
      dealFailed: !analysis.dealMade,
      summary: analysis.summary,
      finalPrice: fp,
      quantity: qty,
      currency: sc.currency,
      totalValue: fp * qty,
      outcome,
      myRole: role,
      // Раскрываем секреты противника после окончания игры
      mySecret: mySec,
      opponentSecret: { batna: oppSec.batna, batnaPrice: oppSec.batnaPrice, priorities: oppSec.priorities, redLines: oppSec.redLines },
      agreedTerms: room.state.agreedTerms,
      allResults: room.state.results,
      scenarioTitle: sc.title,
    });
  });
}

app.get('/api/leaderboard', (_, res) => {
  try {
    res.json(db.prepare(`SELECT exporter_name,importer_name,scenario_title,deal_made,final_price,currency,exporter_grade,importer_grade,rounds_played,created_at FROM games ORDER BY created_at DESC LIMIT 30`).all());
  } catch { res.json([]); }
});

app.get('/', (_, res) => res.sendFile(path.join(__dirname, 'index.html')));

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`✅ ВЭД-Переговоры → http://localhost:${PORT}`));
