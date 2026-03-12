require('dotenv').config({ path: __dirname + '/.env' });
const { Pool } = require('pg');

const express = require('express');
const path = require('path');
const https = require('https');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ─────────────────────────────────────────
// KEY POOLS — 5 keys per model
// ─────────────────────────────────────────
const ALL_KEYS = [];
for (let i = 1; i <= 15; i++) {
  const k = process.env['GROQ_KEY_' + i];
  if (k) ALL_KEYS.push(k);
}

const KEY_POOLS = {
  kimi:     { keys: ALL_KEYS.slice(0, 5),  model: 'moonshotai/kimi-k2-instruct',                    idx: 0 },
  maverick: { keys: ALL_KEYS.slice(5, 10), model: 'meta-llama/llama-4-scout-17b-16e-instruct',   idx: 0 },
  qwen:     { keys: ALL_KEYS.slice(10, 15),model: 'qwen/qwen3-32b',                                  idx: 0 }
};


// ─────────────────────────────────────────
// PostgreSQL (Neon)
// ─────────────────────────────────────────
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false }
});

async function initDB() {
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS signals (
        id SERIAL PRIMARY KEY,
        created_at TIMESTAMPTZ DEFAULT NOW(),
        pair VARCHAR(20),
        timeframe VARCHAR(10),
        price NUMERIC,
        elapsed_sec NUMERIC,
        rsi NUMERIC,
        ema50 NUMERIC,
        ema200 NUMERIC,
        macd NUMERIC,
        macd_signal_line NUMERIC,
        macd_histogram NUMERIC,
        macd_crossover VARCHAR(20),
        vol_ratio NUMERIC,
        funding_rate NUMERIC,
        open_interest NUMERIC,
        price_change_24h NUMERIC,
        supports TEXT,
        resistances TEXT,
        kimi_signal VARCHAR(10),
        kimi_strength INTEGER,
        kimi_summary TEXT,
        kimi_entry NUMERIC,
        kimi_tp NUMERIC,
        kimi_sl NUMERIC,
        maverick_verdict VARCHAR(20),
        maverick_signal VARCHAR(10),
        maverick_confidence INTEGER,
        maverick_entry NUMERIC,
        maverick_tp NUMERIC,
        maverick_sl NUMERIC,
        maverick_leverage INTEGER,
        maverick_rr NUMERIC,
        maverick_summary TEXT,
        final_verdict VARCHAR(10),
        final_confidence INTEGER,
        final_leverage INTEGER,
        final_entry_type VARCHAR(10),
        final_entry NUMERIC,
        final_tp NUMERIC,
        final_sl NUMERIC,
        final_tp_pct NUMERIC,
        final_sl_pct NUMERIC,
        final_risk_score INTEGER,
        final_description TEXT,
        final_why TEXT,
        analysts_agreement TEXT,
        entry_instruction TEXT,
        exit_instruction TEXT,
        insights JSONB,
        outcome VARCHAR(10) DEFAULT NULL,
        actual_pnl_pct NUMERIC DEFAULT NULL
      );
    `);
    console.log('[DB] Table signals ready');
  } catch(e) {
    console.error('[DB] Init error:', e.message);
  }
}

console.log(`Loaded ${ALL_KEYS.length} keys. Kimi:${KEY_POOLS.kimi.keys.length} Maverick:${KEY_POOLS.maverick.keys.length} Qwen:${KEY_POOLS.qwen.keys.length}`);

// ─────────────────────────────────────────
// GROQ CALL with key rotation + fallback
// ─────────────────────────────────────────
function callGroq(pool, messages, maxTokens, attempt) {
  attempt = attempt || 0;
  if (attempt >= pool.keys.length) {
    return Promise.reject(new Error('All keys exhausted for model: ' + pool.model));
  }
  const key = pool.keys[pool.idx % pool.keys.length];
  pool.idx = (pool.idx + 1) % pool.keys.length;

  return new Promise(function(resolve, reject) {
    const body = JSON.stringify({
      model: pool.model,
      messages: messages,
      temperature: 0.2,
      max_tokens: maxTokens || 1500,
      response_format: { type: 'json_object' }
    });

    const options = {
      hostname: 'api.groq.com',
      path: '/openai/v1/chat/completions',
      method: 'POST',
      headers: {
        'Authorization': 'Bearer ' + key,
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(body)
      }
    };

    const req = https.request(options, function(res) {
      let data = '';
      res.on('data', function(c) { data += c; });
      res.on('end', function() {
        try {
          const parsed = JSON.parse(data);
          if (parsed.error) {
            const code = parsed.error.code || '';
            if (code === 'rate_limit_exceeded' || code === 'tokens_limit_exceeded' || res.statusCode === 429) {
              console.log(`[${pool.model}] Key rate limited, rotating... (attempt ${attempt + 1})`);
              callGroq(pool, messages, maxTokens, attempt + 1).then(resolve).catch(reject);
            } else {
              reject(new Error(`[${pool.model}] ${parsed.error.message}`));
            }
          } else {
            resolve(parsed.choices[0].message.content);
          }
        } catch(e) { reject(e); }
      });
    });
    req.on('error', function(e) {
      console.log(`[${pool.model}] Request error, rotating...`);
      callGroq(pool, messages, maxTokens, attempt + 1).then(resolve).catch(reject);
    });
    req.write(body);
    req.end();
  });
}

// ─────────────────────────────────────────
// BINANCE — fetch real candles + indicators
// ─────────────────────────────────────────
const TF_MAP = {
  '1м': '1m', '5м': '5m', '15м': '15m', '30м': '30m',
  '1ч': '1h', '4ч': '4h', '1д': '1d'
};

function fetchBinance(urlPath) {
  return new Promise(function(resolve, reject) {
    const options = {
      hostname: 'fapi.binance.com',
      path: urlPath,
      method: 'GET',
      headers: { 'User-Agent': 'SecondStep/1.0' }
    };
    const req = https.request(options, function(res) {
      let data = '';
      res.on('data', function(c) { data += c; });
      res.on('end', function() {
        try { resolve(JSON.parse(data)); }
        catch(e) { reject(e); }
      });
    });
    req.on('error', reject);
    req.end();
  });
}

function calcRSI(closes, period) {
  period = period || 14;
  if (closes.length < period + 1) return null;
  let gains = 0, losses = 0;
  for (let i = 1; i <= period; i++) {
    const diff = closes[i] - closes[i - 1];
    if (diff > 0) gains += diff; else losses -= diff;
  }
  let avgGain = gains / period;
  let avgLoss = losses / period;
  for (let i = period + 1; i < closes.length; i++) {
    const diff = closes[i] - closes[i - 1];
    const gain = diff > 0 ? diff : 0;
    const loss = diff < 0 ? -diff : 0;
    avgGain = (avgGain * (period - 1) + gain) / period;
    avgLoss = (avgLoss * (period - 1) + loss) / period;
  }
  if (avgLoss === 0) return 100;
  const rs = avgGain / avgLoss;
  return parseFloat((100 - 100 / (1 + rs)).toFixed(2));
}

function calcEMA(closes, period) {
  if (closes.length < period) return null;
  const k = 2 / (period + 1);
  let ema = closes.slice(0, period).reduce(function(a, b) { return a + b; }, 0) / period;
  for (let i = period; i < closes.length; i++) {
    ema = closes[i] * k + ema * (1 - k);
  }
  return parseFloat(ema.toFixed(8));
}

function calcMACD(closes) {
  if (closes.length < 35) return null;
  const ema12 = calcEMA(closes, 12);
  const ema26 = calcEMA(closes, 26);
  if (!ema12 || !ema26) return null;

  // Вычислить массив MACD Line для последних 20 значений (для Signal Line)
  const macdValues = [];
  for (let i = closes.length - 20; i < closes.length; i++) {
    const e12 = calcEMA(closes.slice(0, i + 1), 12);
    const e26 = calcEMA(closes.slice(0, i + 1), 26);
    if (e12 && e26) macdValues.push(e12 - e26);
  }

  // Signal Line = EMA9 от массива MACD Line
  const signalLine = macdValues.length >= 9 ? calcEMA(macdValues, 9) : null;
  const macdLine = ema12 - ema26;
  const histogram = signalLine !== null ? macdLine - signalLine : null;

  // Crossover
  let crossover = 'none';
  if (macdValues.length >= 2 && signalLine !== null) {
    const prevMacd = macdValues[macdValues.length - 2];
    const prevSignal = macdValues.length >= 10 ? calcEMA(macdValues.slice(0, -1), 9) : null;
    if (prevSignal !== null) {
      if (prevMacd < prevSignal && macdLine > signalLine) crossover = 'bullish';
      else if (prevMacd > prevSignal && macdLine < signalLine) crossover = 'bearish';
    }
  }

  return {
    macd: parseFloat(macdLine.toFixed(4)),
    signal: signalLine !== null ? parseFloat(signalLine.toFixed(4)) : null,
    histogram: histogram !== null ? parseFloat(histogram.toFixed(4)) : null,
    crossover,
    ema12,
    ema26
  };
}

function calcSupportResistance(candles) {
  // Find swing highs/lows from last 100 candles
  const highs = candles.map(function(c) { return parseFloat(c[2]); });
  const lows = candles.map(function(c) { return parseFloat(c[3]); });
  const currentPrice = parseFloat(candles[candles.length - 1][4]);

  // Simple: sort unique rounded levels
  const allLevels = [];
  for (let i = 2; i < candles.length - 2; i++) {
    // Swing high
    if (highs[i] > highs[i-1] && highs[i] > highs[i-2] && highs[i] > highs[i+1] && highs[i] > highs[i+2]) {
      allLevels.push({ price: highs[i], type: 'resistance' });
    }
    // Swing low
    if (lows[i] < lows[i-1] && lows[i] < lows[i-2] && lows[i] < lows[i+1] && lows[i] < lows[i+2]) {
      allLevels.push({ price: lows[i], type: 'support' });
    }
  }

  // Filter: nearest 2 supports below, 2 resistances above
  const supports = allLevels
    .filter(function(l) { return l.type === 'support' && l.price < currentPrice; })
    .sort(function(a, b) { return b.price - a.price; })
    .slice(0, 2);
  const resistances = allLevels
    .filter(function(l) { return l.type === 'resistance' && l.price > currentPrice; })
    .sort(function(a, b) { return a.price - b.price; })
    .slice(0, 2);

  return { supports, resistances };
}

async function getMarketData(symbol, tf) {
  const interval = TF_MAP[tf] || '1h';
  const binanceSymbol = symbol.replace('/', '');

  try {
    const [candles, fundingRaw, oiRaw, ticker24h] = await Promise.all([
      fetchBinance('/fapi/v1/klines?symbol=' + binanceSymbol + '&interval=' + interval + '&limit=500'),
      fetchBinance('/fapi/v1/fundingRate?symbol=' + binanceSymbol + '&limit=1'),
      fetchBinance('/fapi/v1/openInterest?symbol=' + binanceSymbol),
      fetchBinance('/fapi/v1/ticker/24hr?symbol=' + binanceSymbol)
    ]);

    const closes = candles.map(function(c) { return parseFloat(c[4]); });
    const volumes = candles.map(function(c) { return parseFloat(c[5]); });
    const currentPrice = closes[closes.length - 1];

    const rsi = calcRSI(closes, 14);
    const ema50 = calcEMA(closes, 50);
    const ema200 = calcEMA(closes, 200);
    const macdData = calcMACD(closes);
    const sr = calcSupportResistance(candles.slice(-100));

    // Volume analysis: last candle vs 20-period average
    const avgVol = volumes.slice(-21, -1).reduce(function(a, b) { return a + b; }, 0) / 20;
    const lastVol = volumes[volumes.length - 1];
    const volRatio = lastVol / avgVol;

    // Funding rate
    const fundingRate = fundingRaw && fundingRaw[0] ? parseFloat(fundingRaw[0].fundingRate) * 100 : null;

    // Open interest
    const openInterest = oiRaw && oiRaw.openInterest ? parseFloat(oiRaw.openInterest) : null;

    // 24h data
    const priceChange24h = ticker24h ? parseFloat(ticker24h.priceChangePercent) : null;
    const volume24h = ticker24h ? parseFloat(ticker24h.quoteVolume) : null;

    return {
      symbol, tf, currentPrice,
      rsi: rsi ? rsi.toFixed(2) : null,
      ema50, ema200,
      priceVsEma50: ema50 ? (currentPrice > ema50 ? 'выше' : 'ниже') : null,
      priceVsEma200: ema200 ? (currentPrice > ema200 ? 'выше' : 'ниже') : null,
      macd: macdData ? macdData.macd : null,
      macdSignalLine: macdData ? macdData.signal : null,
      macdHistogram: macdData ? macdData.histogram : null,
      macdCrossover: macdData ? macdData.crossover : 'none',
      macdSignal: macdData ? (macdData.macd > 0 ? 'бычий' : 'медвежий') : null,
      volRatio: volRatio.toFixed(2),
      volSignal: volRatio > 1.3 ? 'значительно выше нормы' : volRatio > 1.1 ? 'выше нормы' : volRatio < 0.7 ? 'ниже нормы' : 'в норме',
      fundingRate: fundingRate ? fundingRate.toFixed(4) : null,
      fundingSignal: fundingRate !== null ? (fundingRate > 0.05 ? 'перегрев лонгов' : fundingRate < -0.05 ? 'перегрев шортов' : 'нейтральный') : null,
      openInterest,
      priceChange24h,
      volume24h,
      supports: sr.supports.map(function(s) { return s.price.toFixed(2); }),
      resistances: sr.resistances.map(function(r) { return r.price.toFixed(2); }),
      candlesCount: candles.length
    };
  } catch(e) {
    throw new Error('Binance data error: ' + e.message);
  }
}

// ─────────────────────────────────────────
// ANALYSIS PIPELINE
// ─────────────────────────────────────────

// Step 1: Kimi K2 — Technical Analyst
async function stepKimi(data) {
  const prompt = `Ты профессиональный технический аналитик фьючерсного крипторынка.
Проведи строгий технический анализ на основе реальных данных. Отвечай ТОЛЬКО валидным JSON.

РЫНОЧНЫЕ ДАННЫЕ (${data.symbol}, ${data.tf}):
- Текущая цена: $${data.currentPrice}
- RSI(14): ${data.rsi} ${data.rsi > 70 ? '(перекуплен)' : data.rsi < 30 ? '(перепродан)' : '(нейтральный)'}
- EMA50: $${data.ema50} (цена ${data.priceVsEma50} EMA50)
- EMA200: $${data.ema200} (цена ${data.priceVsEma200} EMA200)
- MACD Line: ${data.macd} | Signal Line: ${data.macdSignalLine} | Histogram: ${data.macdHistogram}
- MACD Signal: ${data.macdSignal} | Crossover: ${data.macdCrossover}
- Объём последней свечи: ${data.volRatio}x от среднего (${data.volSignal})
- Поддержки: ${data.supports.length > 0 ? data.supports.map(function(s) { return '$' + s; }).join(', ') : 'не найдено'}
- Сопротивления: ${data.resistances.length > 0 ? data.resistances.map(function(r) { return '$' + r; }).join(', ') : 'не найдено'}
- Изменение цены 24ч: ${data.priceChange24h}%

Верни JSON:
{
  "technical_signal": "LONG" | "SHORT" | "ЖДАТЬ",
  "signal_strength": число 1-10 (сила сигнала),
  "rsi_analysis": "подробный анализ RSI",
  "ema_analysis": "анализ положения цены относительно EMA50 и EMA200",
  "macd_analysis": "анализ MACD",
  "volume_analysis": "анализ объёма",
  "sr_analysis": "анализ уровней поддержки и сопротивления",
  "pattern": "название паттерна если есть, иначе null",
  "key_level_entry": число (оптимальная цена входа),
  "key_level_tp": число (технический тейк-профит),
  "key_level_sl": число (технический стоп-лосс),
  "technical_summary": "краткое резюме технической картины (2-3 предложения)"
}`;

  const raw = await callGroq(KEY_POOLS.kimi, [
    { role: 'system', content: 'Ты технический аналитик криптофьючерсов. Отвечай только JSON.' },
    { role: 'user', content: prompt }
  ], 1200);
  return JSON.parse(raw);
}

// Step 2: Maverick — Risk Manager
async function stepMaverick(data, kimiResult) {
  const prompt = `Ты риск-менеджер и оценщик торговых сигналов для фьючерсной торговли.
Твоя задача: оценить технический анализ, учесть рыночный сентимент и рассчитать точные параметры сделки.
Отвечай ТОЛЬКО валидным JSON.

РЫНОЧНЫЕ ДАННЫЕ (${data.symbol}, ${data.tf}):
- Текущая цена: $${data.currentPrice}
- Funding Rate: ${data.fundingRate !== null ? data.fundingRate + '% (' + data.fundingSignal + ')' : 'недоступен'}
- Объём 24ч: ${data.volume24h ? '$' + (data.volume24h / 1e6).toFixed(1) + 'M' : 'недоступен'}
- Изменение 24ч: ${data.priceChange24h}%
- MACD Crossover: ${data.macdCrossover} | Histogram: ${data.macdHistogram}

ТЕХНИЧЕСКИЙ АНАЛИЗ (от Kimi K2):
- Сигнал: ${kimiResult.technical_signal} (сила: ${kimiResult.signal_strength}/10)
- Резюме: ${kimiResult.technical_summary}
- Паттерн: ${kimiResult.pattern || 'не выявлен'}
- Предложенный вход: $${kimiResult.key_level_entry}
- Предложенный TP: $${kimiResult.key_level_tp}
- Предложенный SL: $${kimiResult.key_level_sl}

ОЦЕНИ:
1. Согласен ли ты с техническим сигналом?
2. Корректны ли уровни TP/SL с учётом риска?
3. Какое плечо безопасно при данной волатильности?
4. Есть ли риски которые технический анализ не учёл (funding rate, объём и т.д.)?

Верни JSON:
{
  "risk_verdict": "ПОДТВЕРЖДАЮ" | "КОРРЕКТИРУЮ" | "ОТКЛОНЯЮ",
  "risk_verdict_reason": "почему подтверждаешь/корректируешь/отклоняешь",
  "adjusted_signal": "LONG" | "SHORT" | "ЖДАТЬ",
  "confidence": число 40-95,
  "entry_type": "market" | "limit",
  "entry_price": число,
  "entry_reason": "почему именно этот тип входа и эта цена",
  "tp": число,
  "sl": число,
  "leverage": число (1-20, реалистичное для данной волатильности),
  "risk_score": число 1-10 (1=минимальный риск, 10=максимальный),
  "risk_reward_ratio": число (соотношение TP/SL),
  "funding_impact": "влияние funding rate на позицию",
  "risk_summary": "краткое резюме рисков (2-3 предложения)"
}`;

  const raw = await callGroq(KEY_POOLS.maverick, [
    { role: 'system', content: 'Ты риск-менеджер фьючерсной торговли. Отвечай только JSON.' },
    { role: 'user', content: prompt }
  ], 1200);
  return JSON.parse(raw);
}

// Step 3: Qwen3 — Final Judge + Full Description
async function stepQwen(data, kimiResult, maverickResult) {
  const prompt = `Ты финальный аналитик и главный советник трейдера. Ты получил два независимых анализа.
Твоя задача: принять ФИНАЛЬНОЕ взвешенное решение и дать трейдеру ПОЛНОЕ, понятное объяснение.
Отвечай ТОЛЬКО валидным JSON.

РЫНОЧНЫЕ ДАННЫЕ (${data.symbol}, ${data.tf}):
- Цена: $${data.currentPrice}
- RSI: ${data.rsi}
- EMA50/200: цена ${data.priceVsEma50}/${data.priceVsEma200}
- MACD: ${data.macdSignal}
- Объём: ${data.volSignal}
- Funding: ${data.fundingRate !== null ? data.fundingRate + '% (' + data.fundingSignal + ')' : 'н/д'}
- Поддержки: ${data.supports.join(', ') || 'н/д'}
- Сопротивления: ${data.resistances.join(', ') || 'н/д'}

ТЕХНИЧЕСКИЙ АНАЛИТИК (Kimi K2):
- Сигнал: ${kimiResult.technical_signal} | Сила: ${kimiResult.signal_strength}/10
- ${kimiResult.technical_summary}

РИСК-МЕНЕДЖЕР (Maverick):
- Вердикт: ${maverickResult.risk_verdict} → ${maverickResult.adjusted_signal}
- Уверенность: ${maverickResult.confidence}%
- Вход: ${maverickResult.entry_type} @ $${maverickResult.entry_price}
- TP: $${maverickResult.tp} | SL: $${maverickResult.sl} | Плечо: ×${maverickResult.leverage}
- Риск/Прибыль: ${maverickResult.risk_reward_ratio}
- ${maverickResult.risk_summary}

Если аналитики расходятся — объясни почему ты принял то или иное решение.

Верни JSON:
{
  "final_verdict": "LONG" | "SHORT" | "ЖДАТЬ",
  "final_confidence": число 40-95,
  "final_leverage": число,
  "final_entry_type": "market" | "limit",
  "final_entry_price": число,
  "final_tp": число,
  "final_sl": число,
  "final_risk_score": число 1-10,
  "tp_pct": число (% от цены входа),
  "sl_pct": число (% от цены входа),

  "full_description": "ПОЛНОЕ описание сигнала для трейдера — минимум 5 предложений. Объясни: что происходит на рынке, почему именно этот сигнал, что говорят индикаторы, какие риски, что должно произойти чтобы сигнал сработал. Пиши понятно, как опытный трейдер объясняет новичку.",

  "why_this_signal": "Конкретное объяснение почему ИМЕННО ЭТОТ сигнал (LONG/SHORT/ЖДАТЬ) — что из данных привело к этому выводу. Минимум 3 предложения.",

  "analysts_agreement": "согласились оба аналитика или нет, и почему",

  "entry_instruction": "точная инструкция для входа: когда входить, при каком условии",

  "exit_instruction": "точная инструкция для выхода: где TP, где SL, при каких условиях двигать стоп",

  "insights": [
    {"icon": "эмодзи", "tag": "Технический" | "Ликвидация" | "Паттерн" | "Аномалия" | "Инсайт" | "Риск", "text": "конкретный инсайт на основе реальных данных"},
    {"icon": "эмодзи", "tag": "...", "text": "..."},
    {"icon": "эмодзи", "tag": "...", "text": "..."},
    {"icon": "эмодзи", "tag": "...", "text": "..."}
  ],

  "volatility_24h": число
}`;

  const raw = await callGroq(KEY_POOLS.qwen, [
    { role: 'system', content: 'Ты главный аналитик крипто-фьючерсного трейдинга. Отвечай только JSON. Пиши на русском языке.' },
    { role: 'user', content: prompt }
  ], 2000);
  return JSON.parse(raw);
}

// ─────────────────────────────────────────
// API ENDPOINT
// ─────────────────────────────────────────
app.post('/api/analyze', async function(req, res) {
  const startTime = Date.now();
  try {
    const { pair, timeframe } = req.body;
    if (!pair || !timeframe) return res.status(400).json({ error: 'pair and timeframe required' });

    console.log(`\n[PIPELINE] ${pair} ${timeframe}`);

    // Step 0: Real market data from Binance
    console.log('[1/4] Fetching Binance data...');
    const marketData = await getMarketData(pair, timeframe);
    console.log(`[1/4] Done. Price=$${marketData.currentPrice} RSI=${marketData.rsi}`);

    // Step 1: Kimi K2
    console.log('[2/4] Kimi K2 technical analysis...');
    const kimiResult = await stepKimi(marketData);
    console.log(`[2/4] Kimi: ${kimiResult.technical_signal} (strength: ${kimiResult.signal_strength})`);

    // Step 2: Maverick
    console.log('[3/4] Maverick risk assessment...');
    const maverickResult = await stepMaverick(marketData, kimiResult);
    console.log(`[3/4] Maverick: ${maverickResult.risk_verdict} → ${maverickResult.adjusted_signal} (conf: ${maverickResult.confidence}%)`);

    // Step 3: Qwen3
    console.log('[4/4] Qwen3 final judgment...');
    const qwenResult = await stepQwen(marketData, kimiResult, maverickResult);
    console.log(`[4/4] Final: ${qwenResult.final_verdict} (conf: ${qwenResult.final_confidence}%)`);

    const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
    console.log(`[DONE] Pipeline completed in ${elapsed}s`);


    // ─── Логирование в PostgreSQL (non-blocking) ───
    pool.query(
      `INSERT INTO signals (
        pair, timeframe, price, elapsed_sec,
        rsi, ema50, ema200, macd, macd_signal_line, macd_histogram, macd_crossover,
        vol_ratio, funding_rate, open_interest, price_change_24h, supports, resistances,
        kimi_signal, kimi_strength, kimi_summary, kimi_entry, kimi_tp, kimi_sl,
        maverick_verdict, maverick_signal, maverick_confidence, maverick_entry, maverick_tp, maverick_sl, maverick_leverage, maverick_rr, maverick_summary,
        final_verdict, final_confidence, final_leverage, final_entry_type, final_entry, final_tp, final_sl, final_tp_pct, final_sl_pct, final_risk_score,
        final_description, final_why, analysts_agreement, entry_instruction, exit_instruction, insights
      ) VALUES (
        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,
        $18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,
        $33,$34,$35,$36,$37,$38,$39,$40,$41,$42,$43,$44,$45,$46,$47,$48
      )`,
      [
        pair, timeframe, marketData.currentPrice, parseFloat(elapsed),
        marketData.rsi, marketData.ema50, marketData.ema200,
        marketData.macd, marketData.macdSignalLine, marketData.macdHistogram, marketData.macdCrossover,
        marketData.volRatio, marketData.fundingRate, marketData.openInterest, marketData.priceChange24h,
        JSON.stringify(marketData.supports), JSON.stringify(marketData.resistances),
        kimiResult.technical_signal, kimiResult.signal_strength, kimiResult.technical_summary,
        kimiResult.key_level_entry, kimiResult.key_level_tp, kimiResult.key_level_sl,
        maverickResult.risk_verdict, maverickResult.adjusted_signal, maverickResult.confidence,
        maverickResult.entry_price, maverickResult.tp, maverickResult.sl,
        maverickResult.leverage, maverickResult.risk_reward_ratio, maverickResult.risk_summary,
        qwenResult.final_verdict, qwenResult.final_confidence, qwenResult.final_leverage,
        qwenResult.final_entry_type, qwenResult.final_entry_price,
        qwenResult.final_tp, qwenResult.final_sl, qwenResult.tp_pct, qwenResult.sl_pct,
        qwenResult.final_risk_score, qwenResult.full_description, qwenResult.why_this_signal,
        qwenResult.analysts_agreement, qwenResult.entry_instruction, qwenResult.exit_instruction,
        JSON.stringify(qwenResult.insights || [])
      ]
    ).then(() => console.log('[DB] Signal logged')).catch(e => console.error('[DB] Insert error:', e.message));

    // Build final response
    const price = marketData.currentPrice;
    res.json({
      ok: true,
      elapsed: elapsed,
      market: {
        price: price,
        rsi: marketData.rsi,
        ema50: marketData.ema50,
        ema200: marketData.ema200,
        macdSignal: marketData.macdSignal,
        volSignal: marketData.volSignal,
        fundingRate: marketData.fundingRate,
        fundingSignal: marketData.fundingSignal,
        priceChange24h: marketData.priceChange24h,
        supports: marketData.supports,
        resistances: marketData.resistances,
        priceVsEma50: marketData.priceVsEma50,
        priceVsEma200: marketData.priceVsEma200
      },
      pipeline: {
        kimi: { signal: kimiResult.technical_signal, strength: kimiResult.signal_strength, summary: kimiResult.technical_summary },
        maverick: { verdict: maverickResult.risk_verdict, signal: maverickResult.adjusted_signal, confidence: maverickResult.confidence, summary: maverickResult.risk_summary },
        qwen: { verdict: qwenResult.final_verdict, confidence: qwenResult.final_confidence }
      },
      analysis: {
        verdict: qwenResult.final_verdict,
        confidence: qwenResult.final_confidence,
        leverage: qwenResult.final_leverage,
        entry_type: qwenResult.final_entry_type,
        entry_price: qwenResult.final_entry_price,
        tp_price: qwenResult.final_tp,
        sl_price: qwenResult.final_sl,
        tp_pct: qwenResult.tp_pct,
        sl_pct: qwenResult.sl_pct,
        risk_score: qwenResult.final_risk_score,
        volatility_24h: qwenResult.volatility_24h,
        full_description: qwenResult.full_description,
        why_this_signal: qwenResult.why_this_signal,
        analysts_agreement: qwenResult.analysts_agreement,
        entry_instruction: qwenResult.entry_instruction,
        exit_instruction: qwenResult.exit_instruction,
        entry_comment: qwenResult.entry_instruction,
        insights: qwenResult.insights,
        indicators: {
          rsi_status: marketData.rsi > 70 ? 'Перекуплен' : marketData.rsi < 30 ? 'Перепродан' : 'Норма',
          macd_signal: marketData.macdSignal === 'бычий' ? 'Бычий' : 'Медвежий',
          ema50_signal: marketData.priceVsEma50 === 'выше' ? 'Выше' : 'Ниже',
          ema200_signal: marketData.priceVsEma200 === 'выше' ? 'Выше' : 'Ниже',
          volume_signal: marketData.volRatio > 1.1 ? 'Растёт' : marketData.volRatio < 0.9 ? 'Падает' : 'Нейтральный'
        }
      }
    });
  } catch(e) {
    console.error('[ERROR]', e.message);
    res.status(500).json({ error: e.message });
  }
});


// ─────────────────────────────────────────
// HISTORY & STATS ENDPOINTS
// ─────────────────────────────────────────

// GET /api/signals — последние 100 сигналов
app.get('/api/signals', async function(req, res) {
  try {
    const limit = parseInt(req.query.limit) || 100;
    const result = await pool.query(
      'SELECT id, created_at, pair, timeframe, price, final_verdict, final_confidence, final_entry, final_tp, final_sl, final_tp_pct, final_sl_pct, final_leverage, final_risk_score, outcome, actual_pnl_pct, kimi_signal, maverick_signal, macd_crossover, rsi FROM signals ORDER BY created_at DESC LIMIT $1',
      [Math.min(limit, 500)]
    );
    res.json({ ok: true, count: result.rows.length, signals: result.rows });
  } catch(e) {
    res.status(500).json({ error: e.message });
  }
});

// GET /api/signals/:id — полный сигнал
app.get('/api/signals/:id', async function(req, res) {
  try {
    const result = await pool.query('SELECT * FROM signals WHERE id=$1', [req.params.id]);
    if (result.rows.length === 0) return res.status(404).json({ error: 'Not found' });
    res.json({ ok: true, signal: result.rows[0] });
  } catch(e) {
    res.status(500).json({ error: e.message });
  }
});

// PATCH /api/signals/:id/outcome — обновить результат сделки
app.patch('/api/signals/:id/outcome', async function(req, res) {
  try {
    const { outcome, actual_pnl_pct } = req.body;
    if (!['win', 'loss', 'open'].includes(outcome)) {
      return res.status(400).json({ error: 'outcome must be: win / loss / open' });
    }
    await pool.query(
      'UPDATE signals SET outcome=$1, actual_pnl_pct=$2 WHERE id=$3',
      [outcome, actual_pnl_pct || null, req.params.id]
    );
    res.json({ ok: true });
  } catch(e) {
    res.status(500).json({ error: e.message });
  }
});

// GET /api/stats — статистика
app.get('/api/stats', async function(req, res) {
  try {
    const r = await pool.query(`
      SELECT
        COUNT(*) AS total,
        COUNT(*) FILTER (WHERE outcome='win')  AS wins,
        COUNT(*) FILTER (WHERE outcome='loss') AS losses,
        COUNT(*) FILTER (WHERE outcome IS NULL OR outcome='open') AS open_trades,
        ROUND(
          COUNT(*) FILTER (WHERE outcome='win') * 100.0 /
          NULLIF(COUNT(*) FILTER (WHERE outcome IN ('win','loss')), 0), 1
        ) AS win_rate,
        ROUND(AVG(actual_pnl_pct) FILTER (WHERE actual_pnl_pct IS NOT NULL), 2) AS avg_pnl_pct,
        ROUND(AVG(final_confidence), 1) AS avg_confidence,
        ROUND(AVG(final_risk_score), 1) AS avg_risk_score
      FROM signals
    `);
    const byPair = await pool.query(`
      SELECT pair,
        COUNT(*) AS total,
        COUNT(*) FILTER (WHERE outcome='win') AS wins,
        ROUND(
          COUNT(*) FILTER (WHERE outcome='win') * 100.0 /
          NULLIF(COUNT(*) FILTER (WHERE outcome IN ('win','loss')), 0), 1
        ) AS win_rate
      FROM signals GROUP BY pair ORDER BY total DESC
    `);
    const byVerdict = await pool.query(`
      SELECT final_verdict, COUNT(*) AS count
      FROM signals GROUP BY final_verdict ORDER BY count DESC
    `);
    const byTimeframe = await pool.query(`
      SELECT timeframe, COUNT(*) AS total,
        ROUND(
          COUNT(*) FILTER (WHERE outcome='win') * 100.0 /
          NULLIF(COUNT(*) FILTER (WHERE outcome IN ('win','loss')), 0), 1
        ) AS win_rate
      FROM signals GROUP BY timeframe ORDER BY total DESC
    `);
    res.json({
      ok: true,
      ...r.rows[0],
      by_pair: byPair.rows,
      by_verdict: byVerdict.rows,
      by_timeframe: byTimeframe.rows
    });
  } catch(e) {
    res.status(500).json({ error: e.message });
  }
});

app.get('*', function(req, res) {  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

initDB().then(() => {
  app.listen(process.env.PORT || 3000, function() {
    console.log('[KotvukAI] Server running on port ' + (process.env.PORT || 3000) + ' with ' + ALL_KEYS.length + ' Groq keys');
  });
}).catch(e => {
  console.error('[KotvukAI] Failed to init DB:', e.message);
  app.listen(process.env.PORT || 3000, function() {
    console.log('[KotvukAI] Server running WITHOUT DB on port ' + (process.env.PORT || 3000));
  });
});
