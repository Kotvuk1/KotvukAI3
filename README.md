# KotvukAI Server

AI-торговый ассистент для Binance Futures. 3 LLM модели (Kimi K2, Llama 4, Qwen3) через Groq API с ротацией ключей + PostgreSQL логирование.

## Установка
npm install

## Настройка
cp .env.example .env
# Заполни GROQ_KEY_1..15 и DATABASE_URL

## Запуск
node server_3001.js

## API
- POST /api/analyze — анализ пары { pair, timeframe }
- GET /api/signals — история сигналов
- GET /api/stats — статистика win rate
- PATCH /api/signals/:id/outcome — обновить результат { outcome, actual_pnl_pct }
