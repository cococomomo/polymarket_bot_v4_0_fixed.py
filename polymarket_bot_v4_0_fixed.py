"""
╔══════════════════════════════════════════════════════════════════╗
║        POLYMARKET AI TRADING BOT  v4.0                          ║
║        Sports Odds Arbitrage Engine                             ║
╠══════════════════════════════════════════════════════════════════╣
║                                                                  ║
║  STRATEGIE: Externe Buchmacher vs. Polymarket-Preisvergleich    ║
║                                                                  ║
║  Wie RN1 und sovereign2013 es machen:                           ║
║  1. Holt faire Wahrscheinlichkeiten von Pinnacle/Bet365         ║
║  2. Vergleicht mit Polymarket-Preisen                           ║
║  3. Kauft wenn Polymarket UNTERBEWERTET ist (Edge > 5%)         ║
║  4. Kelly-Sizing: größerer Einsatz bei größerem Edge            ║
║  5. Zinseszins: Gewinne sofort wieder einsetzen                 ║
║                                                                  ║
║  BENÖTIGT:                                                       ║
║  - The Odds API Key (the-odds-api.com)                          ║
║  - Telegram Bot Token + Chat-ID                                 ║
║  - OpenAI oder DeepSeek API Key                                 ║
║                                                                  ║
╚══════════════════════════════════════════════════════════════════╝
"""

# ══════════════════════════════════════════════════════════════════
# 1. IMPORTS
# ══════════════════════════════════════════════════════════════════

import os, sys, json, time, signal, sqlite3, hashlib, re
import logging, threading, queue, logging.handlers
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass, field
from typing import Optional, Any
from collections import defaultdict, deque
from dotenv import load_dotenv

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    from openai import OpenAI as _OpenAIClient, RateLimitError as _RateLimitError
    _OPENAI_OK = True
except ImportError:
    _OPENAI_OK = False
    _RateLimitError = Exception

try:
    import yaml
    _YAML_OK = True
except ImportError:
    _YAML_OK = False

try:
    import telebot
    _TELEGRAM_LIB = True
except ImportError:
    _TELEGRAM_LIB = False

try:
    from py_clob_client.client import ClobClient as _RawClobClient
    from py_clob_client.clob_types import MarketOrderArgs, OrderType
    from py_clob_client.order_builder.constants import BUY as CLOB_BUY
    _CLOB_OK = True
except ImportError:
    _CLOB_OK = False

load_dotenv()

# ══════════════════════════════════════════════════════════════════
# 2. KONFIGURATION
# ══════════════════════════════════════════════════════════════════

class Config:

    def __init__(self, yaml_path: str = "config_v4.yaml"):
        raw = self._load_yaml(yaml_path)
        erw = raw.get("erweitert", {})

        self.modus           = raw.get("modus", "beginner").lower()
        self.risiko          = raw.get("risiko", "sicher").lower()
        self.is_beginner     = (self.modus == "beginner")
        self.STARTING_CAPITAL = float(raw.get("startkapital_usdc", 500))
        self.PAPER_TRADING   = bool(raw.get("paper_trading", True))

        # KI
        self.KI_ANBIETER = raw.get("ki_anbieter", "openai").lower()
        _def_model = {"openai": "gpt-4o-mini", "deepseek": "deepseek-chat"}.get(
            self.KI_ANBIETER, "gpt-4o-mini")
        self.AI_MODEL    = raw.get("ki_modell", _def_model) or _def_model
        self.AI_API_KEY  = os.getenv("AI_API_KEY",
                           os.getenv("OPENAI_API_KEY",
                           os.getenv("DEEPSEEK_API_KEY", "")))
        _def_url = "https://api.deepseek.com" if self.KI_ANBIETER == "deepseek" else None
        self.AI_BASE_URL = raw.get("ki_base_url",
                           os.getenv("AI_BASE_URL", _def_url or "")) or None

        # The Odds API
        self.ODDS_API_KEY   = os.getenv("ODDS_API_KEY", "")
        self.ODDS_API_URL   = "https://api.the-odds-api.com/v4"
        # Welche Buchmacher als Referenz (Pinnacle = schärfste Quoten)
        self.ODDS_BOOKMAKERS = raw.get("odds_bookmakers",
            "pinnacle,draftkings,fanduel,betmgm,williamhill")
        # Mindest-Edge um zu handeln (5% = sehr konservativ, gut zum Start)
        self.MIN_EDGE        = float(erw.get("min_edge", 0.05))
        # Regionen für Odds API
        self.ODDS_REGIONS    = raw.get("odds_regionen", "us,eu,uk,au")

        # Sport-Kategorien die Polymarket anbietet und wir scannen
        # Mapping: Polymarket-Name → Odds API sport_key
        self.SPORT_MAPPING = {
            "basketball_nba":     "NBA",
            "basketball_ncaab":   "NCAA Basketball",
            "americanfootball_nfl": "NFL",
            "baseball_mlb":       "MLB",
            "soccer_epl":         "EPL",
            "soccer_spain_la_liga": "LaLiga",
            "tennis_atp_french_open": "Tennis ATP",
            "tennis_wta_french_open": "Tennis WTA",
            "icehockey_nhl":      "NHL",
            "mma_mixed_martial_arts": "MMA",
            "esports_csgo":       "CS:GO",
        }

        # Trading-Parameter
        self.MIN_CONFIDENCE      = float(erw.get("min_konfidenz", 0.55))
        self.KELLY_FRACTION      = float(erw.get("kelly_faktor", 0.20))
        self.MAX_POSITION_PCT    = float(erw.get("max_position_pct", 0.05))
        self.MAX_DRAWDOWN_DAILY  = float(erw.get("max_tages_verlust", 0.08))
        self.MAX_DRAWDOWN_TOTAL  = float(erw.get("max_gesamt_verlust", 0.25))
        self.MAX_OPEN_POSITIONS  = int(erw.get("max_offene_positionen", 10))
        self.MAX_TRADES_PER_DAY  = int(erw.get("max_trades_pro_tag", 50))
        self.MIN_MARKET_VOLUME   = float(erw.get("min_markt_volumen", 1000))
        self.MIN_POSITION_USDC   = 5.0

        # Timing
        self.SCAN_INTERVAL       = 60     # Alle 60 Sekunden scannen
        self.ODDS_CACHE_SECS     = 300    # Odds 5 Min cachen
        self.MAIN_LOOP_SLEEP     = 5
        self.HEARTBEAT_INTERVAL  = 600
        self.LEARNING_HOUR_UTC   = 3

        # Telegram
        self.REQUIRE_TRADE_CONFIRM = self.is_beginner
        self.CONFIRM_TIMEOUT_SECS  = 300
        self.STOP_CONFIRM_SECS     = 30
        self.TELEGRAM_TOKEN        = os.getenv("TELEGRAM_BOT_TOKEN_V4",
                                     os.getenv("TELEGRAM_BOT_TOKEN", ""))
        self.TELEGRAM_CHAT_ID      = os.getenv("TELEGRAM_CHAT_ID", "")

        # Polymarket
        self.GAMMA_URL    = "https://gamma-api.polymarket.com"
        self.CLOB_URL     = "https://clob.polymarket.com"
        self.DATA_URL     = "https://data-api.polymarket.com"
        self._POLY_PK     = os.getenv("POLYMARKET_PRIVATE_KEY", "")
        self.POLY_FUNDER  = os.getenv("POLYMARKET_FUNDER", "")

        # Dateipfade
        self.DB_PATH      = "polybot_v4.db"
        self.LOG_PATH     = "bot_v4.log"
        self.STATE_PATH   = "bot_v4_state.json"

        self._param_lock  = threading.Lock()

    def safe_set(self, param: str, value):
        with self._param_lock:
            setattr(self, param, value)

    @staticmethod
    def _load_yaml(path: str) -> dict:
        if not _YAML_OK or not os.path.exists(path):
            return {}
        try:
            with open(path, encoding="utf-8") as f:
                return yaml.safe_load(f) or {}
        except Exception:
            return {}

    @property
    def has_live_key(self) -> bool:
        return bool(self._POLY_PK)

cfg = Config()

# ══════════════════════════════════════════════════════════════════
# 3. LOGGING
# ══════════════════════════════════════════════════════════════════

def _build_logger() -> logging.Logger:
    logger = logging.getLogger("PolyBotV4")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    fmt = logging.Formatter(
        "%(asctime)s │ %(levelname)-8s │ %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    fh = logging.handlers.RotatingFileHandler(
        cfg.LOG_PATH, maxBytes=10*1024*1024, backupCount=5, encoding="utf-8"
    )
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    return logger

log = _build_logger()

# ══════════════════════════════════════════════════════════════════
# 4. HTTP + AI CLIENT
# ══════════════════════════════════════════════════════════════════

def _build_http() -> requests.Session:
    s = requests.Session()
    retry = Retry(total=3, backoff_factor=2,
                  status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods=["GET", "POST"])
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers.update({"Accept": "application/json", "User-Agent": "PolyBotV4/4.0"})
    return s

_http = _build_http()
_ai_client = None

def get_ai():
    global _ai_client
    if _ai_client is None:
        if not _OPENAI_OK:
            raise RuntimeError("pip install openai")
        if not cfg.AI_API_KEY:
            raise RuntimeError("AI_API_KEY fehlt in .env")
        kwargs = {"api_key": cfg.AI_API_KEY}
        if cfg.AI_BASE_URL:
            kwargs["base_url"] = cfg.AI_BASE_URL
        _ai_client = _OpenAIClient(**kwargs)
        log.info(f"✓ KI: {cfg.KI_ANBIETER} / {cfg.AI_MODEL}")
    return _ai_client

# ══════════════════════════════════════════════════════════════════
# 5. RATE LIMITER
# ══════════════════════════════════════════════════════════════════

class RateLimiter:
    def __init__(self, max_req: int = 55):
        self._ts: deque = deque()
        self._lock = threading.Lock()
        self.max_req = max_req

    def acquire(self):
        with self._lock:
            now = time.monotonic()
            while self._ts and self._ts[0] < now - 60:
                self._ts.popleft()
            if len(self._ts) >= self.max_req:
                wait = 60 - (now - self._ts[0]) + 0.1
                if wait > 0:
                    time.sleep(wait)
                now = time.monotonic()
                while self._ts and self._ts[0] < now - 60:
                    self._ts.popleft()
            self._ts.append(time.monotonic())

    @property
    def rpm(self) -> int:
        now = time.monotonic()
        with self._lock:
            return sum(1 for t in self._ts if t >= now - 60)

rate_limiter = RateLimiter()
odds_limiter  = RateLimiter(max_req=10)  # Odds API: schonend abfragen

# ══════════════════════════════════════════════════════════════════
# 6. HILFSFUNKTIONEN
# ══════════════════════════════════════════════════════════════════

def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

def _utc_dt() -> datetime:
    return datetime.now(timezone.utc)

def _sanitize(text: str, max_len: int = 300) -> str:
    if not isinstance(text, str):
        return ""
    clean = " ".join(text.split())
    clean = "".join(ch for ch in clean if ch.isprintable() and ord(ch) < 0x10000)
    return clean[:max_len]

# ══════════════════════════════════════════════════════════════════
# 7. DATENSTRUKTUREN
# ══════════════════════════════════════════════════════════════════

@dataclass
class OddsMarket:
    """Ein Markt von The Odds API (Buchmacher)."""
    id:           str
    sport:        str
    home_team:    str
    away_team:    str
    commence_time: str
    # No-Vig faire Wahrscheinlichkeiten
    home_prob:    float = 0.5
    away_prob:    float = 0.5
    draw_prob:    float = 0.0
    # Welche Buchmacher haben Daten geliefert
    bookmakers:   list = field(default_factory=list)
    # Wie viele Buchmacher haben diese Seite bewertet
    sample_size:  int = 0

@dataclass
class PolyMarket:
    """Ein Markt von Polymarket."""
    id:           str
    question:     str
    yes_price:    float
    no_price:     float
    volume:       float
    end_date:     str
    category:     str     = "General"
    condition_id: str     = ""
    yes_token_id: str     = ""
    no_token_id:  str     = ""
    tick_size:    str     = "0.01"
    neg_risk:     bool    = False

@dataclass
class OddsEdge:
    """Eine erkannte Arbitrage-Möglichkeit: Buchmacher vs. Polymarket."""
    poly_market:    PolyMarket
    odds_market:    OddsMarket
    side:           str    # "YES" oder "NO"
    poly_price:     float  # Polymarket-Preis
    fair_prob:      float  # Buchmacher No-Vig Wahrscheinlichkeit
    edge:           float  # fair_prob - poly_price (positiv = Vorteil)
    kelly_size:     float  = 0.0
    confidence:     float  = 0.0
    reasoning:      str    = ""

@dataclass
class Signal:
    source:         str
    market:         PolyMarket
    side:           str
    confidence:     float
    reasoning:      str
    expected_value: float
    ev_after_fees:  float  = 0.0
    edge:           float  = 0.0
    fair_prob:      float  = 0.0
    fake_news_score: float = 1.0
    ensemble_votes: int    = 0

@dataclass
class Position:
    id:             str
    market_id:      str
    condition_id:   str
    question:       str
    side:           str
    size_usdc:      float
    entry_price:    float
    fair_prob:      float    = 0.0
    edge_at_entry:  float    = 0.0
    tokens_bought:  float    = 0.0
    arb_total_price: float   = 0.0
    opened_at:      str      = ""
    source:         str      = ""
    category:       str      = "Sports"
    status:         str      = "OPEN"
    clob_order_id:  str      = ""

@dataclass
class Trade:
    id:              str
    timestamp:       str
    market_id:       str
    market_question: str
    side:            str
    size_usdc:       float
    entry_price:     float
    confidence:      float
    signal_source:   str
    paper:           bool
    ev_after_fees:   float        = 0.0
    edge_at_entry:   float        = 0.0
    fair_prob:       float        = 0.0
    outcome:         Optional[str] = None
    pnl:             Optional[float] = None
    tokens_bought:   float        = 0.0
    reasoning:       str          = ""
    clob_order_id:   str          = ""

@dataclass
class PortfolioState:
    cash:             float = 0.0
    start_cash:       float = 0.0
    daily_start_cash: float = 0.0
    trades_today:     int   = 0
    last_reset_date:  str   = ""
    circuit_daily:    bool  = False
    circuit_total:    bool  = False
    circuit_manual:   bool  = False
    equity_history:   list  = field(default_factory=list)
    total_odds_calls: int   = 0

    @property
    def circuit_broken(self) -> bool:
        return self.circuit_daily or self.circuit_total or self.circuit_manual

    def equity_trend(self, weeks: int = 3) -> str:
        if len(self.equity_history) < 7:
            return "unbekannt"
        recent = self.equity_history[-7*weeks:]
        if len(recent) < 2:
            return "unbekannt"
        start = float(recent[0].get("cash", self.start_cash) or self.start_cash)
        end   = float(recent[-1].get("cash", self.cash) or self.cash)
        if start <= 0:
            return "unbekannt"
        change = (end - start) / start
        if change > 0.02:  return "aufwärts"
        if change < -0.02: return "abwärts"
        return "seitwärts"

# ══════════════════════════════════════════════════════════════════
# 8. DATENBANK
# ══════════════════════════════════════════════════════════════════

class Database:

    def __init__(self, path: str):
        self.conn = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self._lock = threading.Lock()
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self._init_schema()
        log.info(f"DB v4 bereit: {path}")

    def _init_schema(self):
        with self._lock:
            self.conn.executescript("""
                CREATE TABLE IF NOT EXISTS trades (
                    id              TEXT PRIMARY KEY,
                    timestamp       TEXT NOT NULL,
                    market_id       TEXT NOT NULL,
                    market_question TEXT,
                    side            TEXT NOT NULL,
                    size_usdc       REAL NOT NULL,
                    entry_price     REAL,
                    confidence      REAL,
                    signal_source   TEXT,
                    paper           INTEGER DEFAULT 1,
                    ev_after_fees   REAL DEFAULT 0,
                    edge_at_entry   REAL DEFAULT 0,
                    fair_prob       REAL DEFAULT 0,
                    outcome         TEXT,
                    pnl             REAL,
                    tokens_bought   REAL DEFAULT 0,
                    reasoning       TEXT DEFAULT '',
                    clob_order_id   TEXT DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_v4_trades_ts
                    ON trades(timestamp DESC);

                CREATE TABLE IF NOT EXISTS positions (
                    id              TEXT PRIMARY KEY,
                    market_id       TEXT NOT NULL,
                    condition_id    TEXT DEFAULT '',
                    question        TEXT,
                    side            TEXT NOT NULL,
                    size_usdc       REAL NOT NULL,
                    entry_price     REAL NOT NULL,
                    fair_prob       REAL DEFAULT 0,
                    edge_at_entry   REAL DEFAULT 0,
                    tokens_bought   REAL DEFAULT 0,
                    arb_total_price REAL DEFAULT 0,
                    opened_at       TEXT NOT NULL,
                    source          TEXT,
                    category        TEXT DEFAULT 'Sports',
                    status          TEXT DEFAULT 'OPEN',
                    clob_order_id   TEXT DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_v4_pos_status
                    ON positions(status);

                CREATE TABLE IF NOT EXISTS portfolio_state (
                    key        TEXT PRIMARY KEY,
                    value      TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS odds_log (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp   TEXT NOT NULL,
                    sport       TEXT,
                    home_team   TEXT,
                    away_team   TEXT,
                    fair_prob_home REAL,
                    fair_prob_away REAL,
                    poly_price  REAL,
                    edge        REAL,
                    traded      INTEGER DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS idx_odds_ts
                    ON odds_log(timestamp DESC);

                CREATE TABLE IF NOT EXISTS strategy_stats (
                    strategy       TEXT PRIMARY KEY,
                    total          INTEGER DEFAULT 0,
                    wins           INTEGER DEFAULT 0,
                    losses         INTEGER DEFAULT 0,
                    streak_loss    INTEGER DEFAULT 0,
                    disabled_until TEXT DEFAULT '',
                    avg_edge       REAL DEFAULT 0,
                    last_updated   TEXT
                );

                CREATE TABLE IF NOT EXISTS daily_stats (
                    date          TEXT PRIMARY KEY,
                    start_capital REAL,
                    end_capital   REAL,
                    num_trades    INTEGER DEFAULT 0,
                    wins          INTEGER DEFAULT 0,
                    losses        INTEGER DEFAULT 0,
                    total_pnl     REAL DEFAULT 0,
                    win_rate      REAL DEFAULT 0,
                    avg_edge      REAL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS learning_log (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp   TEXT NOT NULL,
                    analysis    TEXT,
                    adjustments TEXT
                );
            """)
            self.conn.commit()

    # Portfolio
    def save_portfolio(self, p: PortfolioState):
        payload = json.dumps({
            "cash": p.cash, "start_cash": p.start_cash,
            "daily_start_cash": p.daily_start_cash,
            "trades_today": p.trades_today,
            "last_reset_date": p.last_reset_date,
            "circuit_daily": p.circuit_daily,
            "circuit_total": p.circuit_total,
            "circuit_manual": p.circuit_manual,
            "equity_history": p.equity_history[-365:],
            "total_odds_calls": p.total_odds_calls,
        })
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO portfolio_state VALUES ('main',?,?)",
                (payload, _utc_now())
            )
            self.conn.commit()

    def load_portfolio(self) -> Optional[PortfolioState]:
        with self._lock:
            row = self.conn.execute(
                "SELECT value FROM portfolio_state WHERE key='main'"
            ).fetchone()
        if not row:
            return None
        try:
            d = json.loads(row[0])
            p = PortfolioState()
            p.cash             = float(d.get("cash",             cfg.STARTING_CAPITAL))
            p.start_cash       = float(d.get("start_cash",       cfg.STARTING_CAPITAL))
            p.daily_start_cash = float(d.get("daily_start_cash", cfg.STARTING_CAPITAL))
            p.trades_today     = int(  d.get("trades_today",     0))
            p.last_reset_date  = str(  d.get("last_reset_date",  ""))
            p.circuit_daily    = bool( d.get("circuit_daily",    False))
            p.circuit_total    = bool( d.get("circuit_total",    False))
            p.circuit_manual   = bool( d.get("circuit_manual",   False))
            p.equity_history   = list( d.get("equity_history",   []))
            p.total_odds_calls = int(  d.get("total_odds_calls",  0))
            return p
        except Exception as e:
            log.error(f"Portfolio laden: {e}")
            return None

    # Trades
    def save_trade(self, t: Trade):
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO trades VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (t.id, t.timestamp, t.market_id, t.market_question,
                 t.side, t.size_usdc, t.entry_price, t.confidence,
                 t.signal_source, int(t.paper), t.ev_after_fees,
                 t.edge_at_entry, t.fair_prob,
                 t.outcome, t.pnl, t.tokens_bought, t.reasoning, t.clob_order_id)
            )
            self.conn.commit()

    def update_trade_outcome(self, market_id: str, outcome: str, pnl: float = 0.0):
        with self._lock:
            self.conn.execute(
                "UPDATE trades SET outcome=?, pnl=? WHERE market_id=? AND outcome IS NULL",
                (outcome, pnl, market_id)
            )
            self.conn.commit()

    def get_recent_trades(self, limit: int = 100) -> list:
        with self._lock:
            cur = self.conn.execute(
                "SELECT * FROM trades ORDER BY timestamp DESC LIMIT ?", (limit,)
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]

    def get_win_rate_last_n(self, n: int = 50) -> float:
        with self._lock:
            row = self.conn.execute(
                f"SELECT AVG(CASE WHEN outcome='WIN' THEN 1.0 ELSE 0.0 END) "
                f"FROM (SELECT outcome FROM trades WHERE outcome IS NOT NULL "
                f"ORDER BY timestamp DESC LIMIT {n})"
            ).fetchone()
        return float(row[0]) if row and row[0] is not None else 0.0

    def get_avg_edge(self, n: int = 50) -> float:
        with self._lock:
            row = self.conn.execute(
                f"SELECT AVG(edge_at_entry) FROM "
                f"(SELECT edge_at_entry FROM trades ORDER BY timestamp DESC LIMIT {n})"
            ).fetchone()
        return float(row[0]) if row and row[0] is not None else 0.0

    # Positionen
    def save_position(self, pos: Position):
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO positions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (pos.id, pos.market_id, pos.condition_id, pos.question,
                 pos.side, pos.size_usdc, pos.entry_price, pos.fair_prob,
                 pos.edge_at_entry, pos.tokens_bought, pos.arb_total_price,
                 pos.opened_at, pos.source, pos.category,
                 pos.status, pos.clob_order_id)
            )
            self.conn.commit()

    def get_open_positions(self) -> list:
        with self._lock:
            cur = self.conn.execute("SELECT * FROM positions WHERE status='OPEN'")
            rows = cur.fetchall()
        result = []
        for r in rows:
            result.append(Position(
                id=r[0], market_id=r[1], condition_id=r[2] or "",
                question=r[3] or "", side=r[4], size_usdc=r[5],
                entry_price=r[6], fair_prob=r[7] or 0.0,
                edge_at_entry=r[8] or 0.0, tokens_bought=r[9] or 0.0,
                arb_total_price=r[10] or 0.0, opened_at=r[11],
                source=r[12] or "", category=r[13] or "Sports",
                status=r[14], clob_order_id=r[15] or ""
            ))
        return result

    def close_position(self, pos_id: str, status: str):
        with self._lock:
            self.conn.execute(
                "UPDATE positions SET status=? WHERE id=?", (status, pos_id)
            )
            self.conn.commit()

    def count_open_positions(self) -> int:
        with self._lock:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM positions WHERE status='OPEN'"
            ).fetchone()
        return row[0] if row else 0

    # Odds Log
    def log_odds_opportunity(self, sport: str, home: str, away: str,
                              fp_home: float, fp_away: float,
                              poly_price: float, edge: float, traded: bool):
        with self._lock:
            self.conn.execute(
                "INSERT INTO odds_log (timestamp,sport,home_team,away_team,"
                "fair_prob_home,fair_prob_away,poly_price,edge,traded) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (_utc_now(), sport, home, away, fp_home, fp_away,
                 poly_price, edge, int(traded))
            )
            self.conn.commit()

    # Strategie-Stats
    def strategy_record(self, strategy: str, won: bool):
        with self._lock:
            row = self.conn.execute(
                "SELECT total,wins,losses,streak_loss,avg_edge FROM strategy_stats "
                "WHERE strategy=?", (strategy,)
            ).fetchone()
            total  = (row[0] or 0) + 1 if row else 1
            wins   = (row[1] or 0) + (1 if won else 0) if row else int(won)
            losses = (row[2] or 0) + (0 if won else 1) if row else int(not won)
            streak = 0 if won else ((row[3] or 0) + 1 if row else 1)
            disabled = ""
            if streak >= 10:
                disabled = (_utc_dt() + timedelta(hours=24)).isoformat()
                log.warning(f"Strategie {strategy}: 10× Verlust → 24h Pause")
            self.conn.execute(
                "INSERT OR REPLACE INTO strategy_stats "
                "(strategy,total,wins,losses,streak_loss,disabled_until,last_updated) "
                "VALUES (?,?,?,?,?,?,?)",
                (strategy, total, wins, losses, streak, disabled, _utc_now())
            )
            self.conn.commit()

    def strategy_is_disabled(self, strategy: str) -> bool:
        with self._lock:
            row = self.conn.execute(
                "SELECT disabled_until FROM strategy_stats WHERE strategy=?",
                (strategy,)
            ).fetchone()
        if not row or not row[0]:
            return False
        try:
            until = datetime.fromisoformat(row[0])
            if until.tzinfo is None:
                until = until.replace(tzinfo=timezone.utc)
            return _utc_dt() < until
        except Exception:
            return False

    def get_strategy_performance(self) -> dict:
        with self._lock:
            cur = self.conn.execute("""
                SELECT signal_source,
                       COUNT(*) AS total,
                       SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END) AS wins,
                       AVG(edge_at_entry) AS avg_edge,
                       AVG(pnl) AS avg_pnl
                FROM trades WHERE outcome IS NOT NULL
                GROUP BY signal_source
            """)
            result = {}
            for row in cur.fetchall():
                total = row[1] or 0
                wins  = row[2] or 0
                result[row[0]] = {
                    "total": total, "wins": wins,
                    "win_rate": wins/total if total > 0 else 0.0,
                    "avg_edge": row[3] or 0.0,
                    "avg_pnl":  row[4] or 0.0,
                }
            return result

    def save_learning(self, analysis: str, adjustments: str):
        with self._lock:
            self.conn.execute(
                "INSERT INTO learning_log (timestamp,analysis,adjustments) "
                "VALUES (?,?,?)", (_utc_now(), analysis, adjustments)
            )
            self.conn.commit()

    def upsert_daily_stats(self, date_str: str, start_cap: float, end_cap: float,
                            num_trades: int, wins: int, losses: int,
                            total_pnl: float, avg_edge: float):
        wr = wins/num_trades if num_trades > 0 else 0.0
        with self._lock:
            self.conn.execute(
                "INSERT OR REPLACE INTO daily_stats VALUES (?,?,?,?,?,?,?,?,?)",
                (date_str, start_cap, end_cap, num_trades, wins, losses,
                 total_pnl, wr, avg_edge)
            )
            self.conn.commit()

db = Database(cfg.DB_PATH)

# ══════════════════════════════════════════════════════════════════
# 8b. PORTFOLIO INITIALISIERUNG (FIX: war nicht definiert!)
# ══════════════════════════════════════════════════════════════════

def _init_portfolio() -> PortfolioState:
    """Lädt Portfolio aus DB oder erstellt neues."""
    saved = db.load_portfolio()
    if saved and saved.cash > 0:
        log.info(f"Portfolio wiederhergestellt: ${saved.cash:.2f} | "
                 f"circuit_total={saved.circuit_total}")
        return saved
    p = PortfolioState(
        cash             = cfg.STARTING_CAPITAL,
        start_cash       = cfg.STARTING_CAPITAL,
        daily_start_cash = cfg.STARTING_CAPITAL,
        last_reset_date  = _utc_dt().strftime("%Y-%m-%d"),
    )
    db.save_portfolio(p)
    log.info(f"Neues Portfolio: ${p.cash:.2f}")
    return p

portfolio = _init_portfolio()

# ══════════════════════════════════════════════════════════════════
# 8c. TAGES-RESET FUNKTION (FIX: war nicht definiert!)
# ══════════════════════════════════════════════════════════════════

def reset_daily_state():
    """Setzt tägliche Zähler zurück wenn neuer Tag beginnt."""
    today = _utc_dt().strftime("%Y-%m-%d")
    if portfolio.last_reset_date == today:
        return
    # Tages-Stats speichern
    pnl_heute = portfolio.cash - portfolio.daily_start_cash
    wr = db.get_win_rate_last_n(30)
    ae = db.get_avg_edge(30)
    db.upsert_daily_stats(
        date_str  = portfolio.last_reset_date or today,
        start_cap = portfolio.daily_start_cash,
        end_cap   = portfolio.cash,
        num_trades= portfolio.trades_today,
        wins      = 0,  # wird aus trades-Tabelle berechnet
        losses    = 0,
        total_pnl = pnl_heute,
        avg_edge  = ae,
    )
    # Reset
    portfolio.daily_start_cash = portfolio.cash
    portfolio.trades_today     = 0
    portfolio.circuit_daily    = False
    portfolio.last_reset_date  = today
    db.save_portfolio(portfolio)
    log.info(f"Tages-Reset. Kapital: ${portfolio.cash:.2f}")


class OddsEngine:
    """
    Holt Buchmacher-Quoten von The Odds API und berechnet
    faire No-Vig Wahrscheinlichkeiten.

    No-Vig Berechnung (Vig = Buchmacher-Marge entfernen):
    1. Decimal-Odds → implizite Wahrscheinlichkeiten
    2. Summe der Wahrscheinlichkeiten > 100% (= Vig)
    3. Normalisieren: faire Prob = raw_prob / sum_probs

    Beispiel:
    Buchmacher: Team A @1.80 (= 55.6%), Team B @2.10 (= 47.6%)
    Summe = 103.2% → Vig = 3.2%
    Fair: A = 55.6/103.2 = 53.9%, B = 47.6/103.2 = 46.1%
    """

    # Cache: sport_key → [OddsMarket, ...]
    _cache: dict = {}
    _cache_ts: dict = {}
    _lock = threading.Lock()

    # Alle Sports die Polymarket + Odds API gemeinsam haben
    SPORT_KEYS = [
        "basketball_nba",
        "basketball_ncaab",
        "americanfootball_nfl",
        "baseball_mlb",
        "soccer_epl",
        "soccer_spain_la_liga",
        "soccer_germany_bundesliga",
        "soccer_italy_serie_a",
        "soccer_france_ligue_one",
        "icehockey_nhl",
        "tennis_atp_french_open",
        "tennis_wta_french_open",
        "tennis_atp_us_open",
        "mma_mixed_martial_arts",
        "americanfootball_ncaaf",
    ]

    @classmethod
    def get_sports(cls) -> list:
        """Holt alle verfügbaren Sports von der API."""
        if not cfg.ODDS_API_KEY:
            return []
        try:
            odds_limiter.acquire()
            resp = _http.get(
                f"{cfg.ODDS_API_URL}/sports",
                params={"apiKey": cfg.ODDS_API_KEY},
                timeout=10
            )
            if resp.status_code == 200:
                return [s["key"] for s in resp.json() if s.get("active")]
        except Exception as e:
            log.debug(f"get_sports: {e}")
        return cls.SPORT_KEYS

    @classmethod
    def fetch_odds(cls, sport_key: str) -> list[OddsMarket]:
        """
        Holt Odds für einen Sport. Mit 5-Minuten-Cache.
        Gibt Liste von OddsMarket zurück.
        """
        with cls._lock:
            cached_at = cls._cache_ts.get(sport_key, 0)
            if time.monotonic() - cached_at < cfg.ODDS_CACHE_SECS:
                return cls._cache.get(sport_key, [])

        if not cfg.ODDS_API_KEY:
            log.warning("ODDS_API_KEY fehlt in .env!")
            return []

        try:
            odds_limiter.acquire()
            resp = _http.get(
                f"{cfg.ODDS_API_URL}/sports/{sport_key}/odds",
                params={
                    "apiKey":     cfg.ODDS_API_KEY,
                    "regions":    cfg.ODDS_REGIONS,
                    "markets":    "h2h",   # Head-to-Head (Wer gewinnt)
                    "oddsFormat": "decimal",
                    "bookmakers": cfg.ODDS_BOOKMAKERS,
                },
                timeout=10
            )

            # Verbleibende Credits loggen
            remaining = resp.headers.get("x-requests-remaining", "?")
            used      = resp.headers.get("x-requests-used", "?")
            log.info(f"Odds API [{sport_key}]: {remaining} Credits übrig ({used} genutzt)")
            portfolio.total_odds_calls += 1

            if resp.status_code == 401:
                log.error("Odds API: Ungültiger Key! Prüfe ODDS_API_KEY in .env")
                return []
            if resp.status_code == 422:
                log.debug(f"Odds API: {sport_key} nicht verfügbar (kein Spiel gerade)")
                return []
            if resp.status_code != 200:
                log.warning(f"Odds API HTTP {resp.status_code} für {sport_key}")
                return []

            markets = cls._parse_odds(resp.json(), sport_key)
            with cls._lock:
                cls._cache[sport_key]    = markets
                cls._cache_ts[sport_key] = time.monotonic()
            log.info(f"Odds [{sport_key}]: {len(markets)} Märkte geladen")
            return markets

        except Exception as e:
            log.error(f"fetch_odds ({sport_key}): {type(e).__name__}: {e}")
            return []

    @classmethod
    def _parse_odds(cls, data: list, sport: str) -> list[OddsMarket]:
        """
        Parst Odds API Response und berechnet No-Vig Wahrscheinlichkeiten.
        """
        result = []
        for event in data:
            if not isinstance(event, dict):
                continue

            home = event.get("home_team", "")
            away = event.get("away_team", "")
            if not home or not away:
                continue

            # Alle Buchmacher-Quoten sammeln
            all_home_odds = []
            all_away_odds = []
            bookmakers_used = []

            for bk in (event.get("bookmakers") or []):
                bk_name = bk.get("key", "")
                for market in (bk.get("markets") or []):
                    if market.get("key") != "h2h":
                        continue
                    outcomes = {o["name"]: o["price"]
                                for o in (market.get("outcomes") or [])
                                if o.get("price", 0) > 1.0}
                    if home in outcomes and away in outcomes:
                        all_home_odds.append(float(outcomes[home]))
                        all_away_odds.append(float(outcomes[away]))
                        if bk_name not in bookmakers_used:
                            bookmakers_used.append(bk_name)

            if not all_home_odds:
                continue

            # Durchschnitt der Buchmacher-Quoten (robuster als Einzelwert)
            avg_home = sum(all_home_odds) / len(all_home_odds)
            avg_away = sum(all_away_odds) / len(all_away_odds)

            # No-Vig Berechnung
            raw_home = 1.0 / avg_home
            raw_away = 1.0 / avg_away
            total    = raw_home + raw_away

            if total <= 0:
                continue

            fair_home = raw_home / total
            fair_away = raw_away / total

            result.append(OddsMarket(
                id           = event.get("id", ""),
                sport        = sport,
                home_team    = home,
                away_team    = away,
                commence_time= event.get("commence_time", ""),
                home_prob    = round(fair_home, 4),
                away_prob    = round(fair_away, 4),
                bookmakers   = bookmakers_used,
                sample_size  = len(all_home_odds),
            ))

        return result

    @classmethod
    def find_edge(cls, odds_market: OddsMarket,
                  poly_market: PolyMarket) -> Optional[OddsEdge]:
        """
        Vergleicht faire Buchmacher-Wahrscheinlichkeit mit Polymarket-Preis.
        Gibt OddsEdge zurück wenn Edge > MIN_EDGE.

        Kernlogik:
        - Wenn faire Prob für Home > Polymarket YES-Preis → KAUFEN YES
        - Wenn faire Prob für Away > Polymarket NO-Preis → KAUFEN NO
        """
        edges = []

        # YES-Seite prüfen (Home-Team gewinnt)
        if odds_market.home_prob > poly_market.yes_price + cfg.MIN_EDGE:
            edge = odds_market.home_prob - poly_market.yes_price
            edges.append(OddsEdge(
                poly_market = poly_market,
                odds_market = odds_market,
                side        = "YES",
                poly_price  = poly_market.yes_price,
                fair_prob   = odds_market.home_prob,
                edge        = edge,
                confidence  = min(0.95, 0.50 + edge * 2),
                reasoning   = (
                    f"Buchmacher: {odds_market.home_team} gewinnt "
                    f"zu {odds_market.home_prob:.1%} | "
                    f"Polymarket: {poly_market.yes_price:.1%} | "
                    f"Edge: +{edge:.1%} | "
                    f"Sample: {odds_market.sample_size} Buchmacher"
                )
            ))

        # NO-Seite prüfen (Away-Team gewinnt)
        if odds_market.away_prob > poly_market.no_price + cfg.MIN_EDGE:
            edge = odds_market.away_prob - poly_market.no_price
            edges.append(OddsEdge(
                poly_market = poly_market,
                odds_market = odds_market,
                side        = "NO",
                poly_price  = poly_market.no_price,
                fair_prob   = odds_market.away_prob,
                edge        = edge,
                confidence  = min(0.95, 0.50 + edge * 2),
                reasoning   = (
                    f"Buchmacher: {odds_market.away_team} gewinnt "
                    f"zu {odds_market.away_prob:.1%} | "
                    f"Polymarket: {poly_market.no_price:.1%} | "
                    f"Edge: +{edge:.1%} | "
                    f"Sample: {odds_market.sample_size} Buchmacher"
                )
            ))

        if not edges:
            return None

        # Besten Edge zurückgeben
        return max(edges, key=lambda e: e.edge)

odds_engine = OddsEngine()

# ══════════════════════════════════════════════════════════════════
# 11. POLYMARKET API (mit Sport-Fokus)
# ══════════════════════════════════════════════════════════════════

class PolymarketAPI:

    @staticmethod
    def _get(endpoint: str, params: dict = None, timeout: int = 12):
        rate_limiter.acquire()
        url = f"{cfg.GAMMA_URL}{endpoint}"
        try:
            resp = _http.get(url, params=params, timeout=timeout)
            if resp.status_code == 429:
                log.warning("Rate-Limit – warte 30s")
                time.sleep(30)
                return None
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            log.warning(f"PolyAPI {endpoint}: {type(e).__name__}")
        return None

    @classmethod
    def fetch_markets(cls, limit: int = 200) -> list[PolyMarket]:
        """Holt aktive Märkte, sortiert nach Volumen."""
        data = cls._get("/markets", params={
            "limit":     limit,
            "active":    "true",
            "closed":    "false",
            "order":     "volume",
            "ascending": "false",
        })
        if not isinstance(data, list):
            return []

        markets = []
        for m in data:
            try:
                mid = str(m.get("id") or "").strip()
                q   = str(m.get("question") or "").strip()
                if not mid or not q:
                    continue
                vol = float(m.get("volume") or 0)
                if vol < cfg.MIN_MARKET_VOLUME:
                    continue

                yes_p = no_p = 0.5
                yes_tid = no_tid = ""
                tick = "0.01"

                for tok in (m.get("tokens") or []):
                    p   = max(0.001, min(0.999, float(tok.get("price") or 0.5)))
                    tid = str(tok.get("token_id") or tok.get("tokenId") or "")
                    out = str(tok.get("outcome") or "")
                    if out == "Yes":
                        yes_p, yes_tid = p, tid
                    elif out == "No":
                        no_p, no_tid = p, tid

                if m.get("minimum_tick_size"):
                    tick = str(m["minimum_tick_size"])

                markets.append(PolyMarket(
                    id           = mid,
                    question     = q,
                    yes_price    = yes_p,
                    no_price     = no_p,
                    volume       = vol,
                    end_date     = str(m.get("endDate") or ""),
                    category     = str(m.get("category") or "General"),
                    condition_id = str(m.get("conditionId") or ""),
                    yes_token_id = yes_tid,
                    no_token_id  = no_tid,
                    tick_size    = tick,
                    neg_risk     = bool(m.get("negRisk", False)),
                ))
            except Exception as e:
                log.debug(f"Markt-Parse: {e}")

        log.info(f"Polymarket: {len(markets)} Märkte | API: {rate_limiter.rpm}/min")
        return markets

poly_api = PolymarketAPI()

# ══════════════════════════════════════════════════════════════════
# 12. MARKT-MATCHING: ODDS ↔ POLYMARKET
# ══════════════════════════════════════════════════════════════════

class MarketMatcher:
    """
    Verbindet Odds-API-Märkte mit Polymarket-Märkten durch
    intelligentes Fuzzy-Matching der Teamnamen.

    Beispiel:
    Odds API: "Milwaukee Bucks" vs "Dallas Mavericks"
    Polymarket: "Mavericks vs. Bucks" → Match!
    """

    # Sport-Keywords die auf Polymarket auf Sport hinweisen
    SPORT_KEYWORDS = [
        "vs", "vs.", "match", "game", "series",
        # Basketball
        "nba", "bucks", "lakers", "celtics", "warriors", "nets",
        "heat", "bulls", "knicks", "raptors", "nuggets", "suns",
        "76ers", "mavericks", "clippers", "hawks", "hornets",
        "pistons", "pacers", "wizards", "magic", "cavaliers",
        "grizzlies", "blazers", "jazz", "thunder", "spurs",
        "pelicans", "timberwolves", "rockets",
        # Baseball
        "mlb", "yankees", "red sox", "dodgers", "cubs", "mets",
        "giants", "braves", "cardinals", "astros", "rangers",
        # Tennis
        "open", "atp", "wta", "wimbledon", "roland garros",
        # Football
        "nfl", "super bowl", "patriots", "cowboys", "packers",
        # Soccer
        "fc", "united", "city", "real", "barcelona", "madrid",
        "chelsea", "arsenal", "liverpool", "milan",
        # Hockey
        "nhl", "maple leafs", "rangers", "bruins", "canadiens",
        # Esports
        "csgo", "dota", "league of legends", "valorant",
    ]

    @classmethod
    def find_match(cls, odds_m: OddsMarket,
                   poly_markets: list[PolyMarket]) -> Optional[PolyMarket]:
        """
        Sucht den passenden Polymarket-Markt für einen Odds-Markt.
        Nutzt Team-Namen für Matching.
        """
        home_clean = cls._clean(odds_m.home_team)
        away_clean = cls._clean(odds_m.away_team)

        best_match = None
        best_score = 0

        for pm in poly_markets:
            q_clean = cls._clean(pm.question)
            score   = cls._match_score(home_clean, away_clean, q_clean)
            if score > best_score:
                best_score = score
                best_match = pm

        # Mindest-Score für Match (0.6 = beide Teile des Teamnamens gefunden)
        if best_score >= 0.6:
            log.debug(f"Match [{best_score:.2f}]: "
                     f"{odds_m.home_team} vs {odds_m.away_team} → "
                     f"{best_match.question[:50] if best_match else '?'}")
            return best_match
        return None

    @classmethod
    def _clean(cls, text: str) -> str:
        """Normalisiert Text für Vergleich."""
        text = text.lower()
        text = re.sub(r'[^a-z0-9 ]', ' ', text)
        text = " ".join(text.split())
        return text

    @classmethod
    def _match_score(cls, home: str, away: str, question: str) -> float:
        """
        Berechnet Ähnlichkeits-Score zwischen Team-Namen und Markt-Frage.
        """
        score = 0.0

        # Vollständige Team-Namen prüfen
        if home in question:
            score += 0.5
        if away in question:
            score += 0.5

        # Einzelne Wörter prüfen (für "Milwaukee Bucks" → "Bucks")
        for word in home.split():
            if len(word) > 3 and word in question:
                score += 0.2
        for word in away.split():
            if len(word) > 3 and word in question:
                score += 0.2

        return min(score, 1.0)

    @classmethod
    def is_sports_market(cls, pm: PolyMarket) -> bool:
        """Prüft ob ein Polymarket-Markt ein Sport-Markt ist."""
        q = pm.question.lower()
        return any(kw in q for kw in cls.SPORT_KEYWORDS)

matcher = MarketMatcher()

# ══════════════════════════════════════════════════════════════════
# 13. KELLY-RECHNER (angepasst für Odds-Edge)
# ══════════════════════════════════════════════════════════════════

class KellyCalculator:
    """
    Optimales Position-Sizing mit Quarter-Kelly.

    Bei Odds-Edge:
    - Kelly = (edge * (1/price - 1) - (1-edge)) / (1/price - 1)
    - Quarter-Kelly = Kelly * KELLY_FRACTION

    Je größer der Edge, desto größer der Einsatz.
    """

    @staticmethod
    def size_for_edge(edge: OddsEdge) -> float:
        p     = edge.fair_prob
        price = edge.poly_price
        if price <= 0 or price >= 1:
            return cfg.MIN_POSITION_USDC

        # Kelly-Formel für binäre Wette
        payout = (1.0 / price) - 1.0  # Gewinn-Vielfaches
        q      = 1.0 - p
        kelly  = (p * payout - q) / payout if payout > 0 else 0
        kelly  = max(0.0, kelly)

        # Quarter-Kelly × Regime-Faktor
        frac  = kelly * cfg.KELLY_FRACTION
        frac  = min(frac, cfg.MAX_POSITION_PCT)

        size  = portfolio.cash * frac
        size  = max(cfg.MIN_POSITION_USDC, min(size, portfolio.cash * 0.95))

        return round(size, 4)

# ══════════════════════════════════════════════════════════════════
# 14. CIRCUIT BREAKER
# ══════════════════════════════════════════════════════════════════

class CircuitBreaker:

    @staticmethod
    def check() -> tuple[bool, str]:
        if portfolio.circuit_manual:
            return False, "Manuell gestoppt. /resume senden."
        if portfolio.start_cash > 0:
            total_loss = (portfolio.start_cash - portfolio.cash) / portfolio.start_cash
            if total_loss >= cfg.MAX_DRAWDOWN_TOTAL:
                if not portfolio.circuit_total:
                    portfolio.circuit_total = True
                    db.save_portfolio(portfolio)
                return False, f"Gesamt-Verlust {total_loss:.1%}. Manuelles Review nötig."
        if portfolio.daily_start_cash > 0:
            daily_loss = (portfolio.daily_start_cash - portfolio.cash) / portfolio.daily_start_cash
            if daily_loss >= cfg.MAX_DRAWDOWN_DAILY:
                if not portfolio.circuit_daily:
                    portfolio.circuit_daily = True
                    db.save_portfolio(portfolio)
                return False, f"Tages-Verlust {daily_loss:.1%}."
        if portfolio.trades_today >= cfg.MAX_TRADES_PER_DAY:
            return False, f"Tages-Limit {portfolio.trades_today} erreicht."
        if db.count_open_positions() >= cfg.MAX_OPEN_POSITIONS:
            return False, "Max. offene Positionen erreicht."
        if portfolio.cash < cfg.MIN_POSITION_USDC * 3:
            return False, f"Kapital zu gering: ${portfolio.cash:.2f}"
        return True, "OK"

circuit = CircuitBreaker()

# ══════════════════════════════════════════════════════════════════
# 15. PNL-BERECHNUNG (korrekte Binary-Token-Formel)
# ══════════════════════════════════════════════════════════════════

class TokenPnL:

    @staticmethod
    def win_pnl(size_usdc: float, entry_price: float) -> float:
        if entry_price <= 0:
            return 0.0
        return size_usdc * (1.0 / entry_price - 1.0)

    @staticmethod
    def loss_pnl(size_usdc: float) -> float:
        return -size_usdc

    @staticmethod
    def tokens_for_size(size_usdc: float, price: float) -> float:
        if price <= 0:
            return 0.0
        return size_usdc / price

# ══════════════════════════════════════════════════════════════════
# 16. SETTLEMENT CHECKER
# ══════════════════════════════════════════════════════════════════

class SettlementChecker:

    _cache: dict = {}
    _cache_lock = threading.Lock()

    @classmethod
    def check_market_resolved(cls, condition_id: str) -> tuple[bool, Optional[str]]:
        if not condition_id:
            return False, None
        with cls._cache_lock:
            if condition_id in cls._cache:
                entry = cls._cache[condition_id]
                if time.monotonic() - entry["at"] < 300:
                    return entry["resolved"], entry["result"]

        resolved, result = cls._fetch(condition_id)
        with cls._cache_lock:
            cls._cache[condition_id] = {
                "resolved": resolved, "result": result, "at": time.monotonic()
            }
        return resolved, result

    @classmethod
    def _fetch(cls, condition_id: str) -> tuple[bool, Optional[str]]:
        try:
            rate_limiter.acquire()
            resp = _http.get(
                f"{cfg.GAMMA_URL}/markets",
                params={"conditionId": condition_id},
                timeout=8
            )
            if resp.status_code != 200:
                return False, None
            data = resp.json()
            markets = data if isinstance(data, list) else [data]
            for m in markets:
                if not isinstance(m, dict):
                    continue
                active   = m.get("active", True)
                resolved = (not active or bool(m.get("resolved")) or
                            bool(m.get("resolvedAt")))
                if resolved:
                    for tok in (m.get("tokens") or []):
                        if float(tok.get("price") or 0) >= 0.99:
                            return True, str(tok.get("outcome", ""))
                    result = m.get("result") or m.get("winner")
                    if result:
                        return True, str(result)
                    return True, None
        except Exception as e:
            log.debug(f"SettlementChecker: {e}")
        return False, None

settlement_checker = SettlementChecker()


class OddsScanner:
    """
    Hauptstrategie: Vergleicht Buchmacher-Odds mit Polymarket-Preisen.
    Erkennt wenn Polymarket unterbewertet ist → Signal!
    """

    def scan(self, poly_markets: list) -> list[Signal]:
        if not cfg.ODDS_API_KEY:
            log.warning("ODDS_API_KEY fehlt – Odds-Strategie deaktiviert")
            return []
        if db.strategy_is_disabled("ODDS_EDGE"):
            return []

        sports_markets = [m for m in poly_markets if matcher.is_sports_market(m)]
        if not sports_markets:
            log.info("Odds-Scanner: Keine Sport-Märkte gefunden")
            return []

        log.info(f"Odds-Scanner: {len(sports_markets)} Sport-Märkte prüfen")
        signals = []

        for sport_key in list(cfg.SPORT_MAPPING.keys())[:8]:  # Max 8 Sports pro Scan
            odds_markets = odds_engine.fetch_odds(sport_key)
            if not odds_markets:
                continue

            for odds_m in odds_markets:
                # Passendes Polymarket-Markt finden
                poly_m = matcher.find_match(odds_m, sports_markets)
                if not poly_m:
                    continue

                # Edge berechnen
                edge = odds_engine.find_edge(odds_m, poly_m)
                if not edge:
                    continue

                # Edge loggen (auch wenn nicht gehandelt wird)
                db.log_odds_opportunity(
                    sport=sport_key,
                    home=odds_m.home_team, away=odds_m.away_team,
                    fp_home=odds_m.home_prob, fp_away=odds_m.away_prob,
                    poly_price=edge.poly_price, edge=edge.edge,
                    traded=False
                )

                # Signal erzeugen
                kelly_size = KellyCalculator.size_for_edge(edge)
                edge.kelly_size = kelly_size

                ev = edge.edge * (1.0/edge.poly_price - 1.0) - (1.0 - edge.fair_prob)

                signal = Signal(
                    source         = "ODDS_EDGE",
                    market         = poly_m,
                    side           = edge.side,
                    confidence     = edge.confidence,
                    reasoning      = edge.reasoning,
                    expected_value = ev,
                    ev_after_fees  = ev - 0.02,  # ~2% Polymarket-Fee abziehen
                    edge           = edge.edge,
                    fair_prob      = edge.fair_prob,
                    fake_news_score = 1.0,
                    ensemble_votes = edge.odds_market.sample_size,
                )
                signals.append(signal)
                log.info(
                    f"🎯 ODDS-EDGE: {edge.side} {poly_m.question[:50]}… "
                    f"Edge={edge.edge:.1%} Fair={edge.fair_prob:.1%} "
                    f"Poly={edge.poly_price:.1%}"
                )

            time.sleep(0.5)  # Rate-Limit schonen

        if signals:
            # Nach Edge sortieren, besten zuerst
            signals.sort(key=lambda s: s.edge, reverse=True)
            log.info(f"Odds-Scanner: {len(signals)} Signal(e) gefunden")

        return signals

odds_scanner = OddsScanner()

# ══════════════════════════════════════════════════════════════════
# 19. TELEGRAM
# ══════════════════════════════════════════════════════════════════

class TelegramMonitor:

    def __init__(self):
        self._bot    = None
        self._active = False
        self.paused  = False
        self._owner  = cfg.TELEGRAM_CHAT_ID
        self._confirm_queue: queue.Queue = queue.Queue()
        self._pending_stop = False

        if not _TELEGRAM_LIB or not (cfg.TELEGRAM_TOKEN and cfg.TELEGRAM_CHAT_ID):
            log.info("Telegram nicht konfiguriert")
            return
        try:
            self._bot    = telebot.TeleBot(cfg.TELEGRAM_TOKEN, threaded=False)
            self._active = True
            self._register()
            threading.Thread(target=self._bot.infinity_polling,
                             kwargs={"timeout": 20}, daemon=True).start()
            log.info("✓ Telegram v4 aktiv")
        except Exception as e:
            log.warning(f"Telegram: {e}")

    def _is_owner(self, msg) -> bool:
        return str(msg.chat.id) == str(self._owner)

    def _register(self):
        bot = self._bot

        @bot.message_handler(commands=["help"])
        def cmd_help(msg):
            if not self._is_owner(msg): return
            bot.reply_to(msg,
                "📖 *POLYBOT v4.0 BEFEHLE*\n\n"
                "/status   – Kapital, PnL, Edge-Statistik\n"
                "/odds     – Letzte Odds-Vergleiche\n"
                "/trades   – Letzte 5 Trades\n"
                "/positionen – Offene Positionen\n"
                "/stop     – Bot stoppen\n"
                "/notfall  – Sofort-Stopp\n"
                "/resume   – Fortsetzen\n"
                "/pause    – Pausieren\n"
                "/ja       – Bestätigen\n"
                "/nein     – Ablehnen\n"
                "/help     – Diese Hilfe",
                parse_mode="Markdown")

        @bot.message_handler(commands=["status"])
        def cmd_status(msg):
            if not self._is_owner(msg): return
            pnl  = portfolio.cash - portfolio.start_cash
            pct  = pnl / portfolio.start_cash * 100 if portfolio.start_cash else 0
            dpnl = portfolio.cash - portfolio.daily_start_cash
            wr   = db.get_win_rate_last_n(50)
            avg_e = db.get_avg_edge(50)
            cb   = ("🔴 " + ("GESAMT" if portfolio.circuit_total else
                             "TÄGLICH" if portfolio.circuit_daily else "MANUELL")
                    if portfolio.circuit_broken else "🟢 OK")
            mode = "📄 PAPER" if cfg.PAPER_TRADING else "💰 LIVE"
            odds_ok = "✓" if cfg.ODDS_API_KEY else "✗ fehlt"
            bot.reply_to(msg,
                f"📊 *STATUS v4.0 – Odds Arbitrage*\n"
                f"Kapital: `${portfolio.cash:.2f}`\n"
                f"Gesamt-PnL: `{pnl:+.2f}$ ({pct:+.1f}%)`\n"
                f"Heute: `{dpnl:+.2f}$`\n"
                f"Win-Rate (50): `{wr:.1%}`\n"
                f"Ø Edge (50): `{avg_e:.1%}`\n"
                f"Offene Pos.: `{db.count_open_positions()}`\n"
                f"Modus: `{mode}`\n"
                f"Odds API: `{odds_ok}`\n"
                f"Odds Calls: `{portfolio.total_odds_calls}`\n"
                f"Circuit: `{cb}`",
                parse_mode="Markdown")

        @bot.message_handler(commands=["odds"])
        def cmd_odds(msg):
            if not self._is_owner(msg): return
            with db._lock:
                cur = db.conn.execute(
                    "SELECT home_team, away_team, poly_price, edge, traded, timestamp "
                    "FROM odds_log ORDER BY timestamp DESC LIMIT 10"
                )
                rows = cur.fetchall()
            if not rows:
                bot.reply_to(msg, "Noch keine Odds-Daten."); return
            lines = ["📈 *Letzte Odds-Vergleiche:*\n"]
            for r in rows:
                icon = "✅" if r[4] else "👁"
                lines.append(
                    f"{icon} {r[0][:15]} vs {r[1][:15]}\n"
                    f"   Poly: {r[2]:.1%} | Edge: {r[3]:+.1%}"
                )
            bot.reply_to(msg, "\n".join(lines), parse_mode="Markdown")

        @bot.message_handler(commands=["trades"])
        def cmd_trades(msg):
            if not self._is_owner(msg): return
            trades = db.get_recent_trades(5)
            if not trades:
                bot.reply_to(msg, "Noch keine Trades."); return
            lines = ["📈 *Letzte 5 Trades:*\n"]
            for t in trades:
                icon = "✅" if t.get("outcome")=="WIN" else (
                       "❌" if t.get("outcome")=="LOSS" else "⏳")
                edge = t.get("edge_at_entry", 0) or 0
                pnl  = t.get("pnl") or 0
                lines.append(
                    f"{icon} {t.get('side')} ${t.get('size_usdc',0):.0f} "
                    f"Edge:{edge:.1%} PnL:{pnl:+.2f}$\n"
                    f"  {t.get('market_question','?')[:45]}…"
                )
            bot.reply_to(msg, "\n".join(lines), parse_mode="Markdown")

        @bot.message_handler(commands=["positionen"])
        def cmd_pos(msg):
            if not self._is_owner(msg): return
            positions = db.get_open_positions()
            if not positions:
                bot.reply_to(msg, "Keine offenen Positionen."); return
            lines = ["📋 *Offene Positionen:*\n"]
            for p in positions:
                try:
                    opened = datetime.fromisoformat(p.opened_at)
                    if opened.tzinfo is None:
                        opened = opened.replace(tzinfo=timezone.utc)
                    age_h = (_utc_dt() - opened).total_seconds() / 3600
                except Exception:
                    age_h = 0
                pot_win = TokenPnL.win_pnl(p.size_usdc, p.entry_price)
                lines.append(
                    f"• {p.question[:40]}…\n"
                    f"  {p.side} ${p.size_usdc:.0f} @ {p.entry_price:.3f} | "
                    f"Edge:{p.edge_at_entry:.1%} | Pot:+${pot_win:.2f} | {age_h:.1f}h"
                )
            bot.reply_to(msg, "\n".join(lines), parse_mode="Markdown")

        @bot.message_handler(commands=["stop"])
        def cmd_stop(msg):
            if not self._is_owner(msg): return
            self._pending_stop = True
            self.send(f"🛑 Wirklich stoppen? /ja oder /nein ({cfg.STOP_CONFIRM_SECS}s)")
            def _auto():
                time.sleep(cfg.STOP_CONFIRM_SECS)
                if self._pending_stop:
                    self._pending_stop = False
                    self.send("↩️ Stop abgebrochen.")
            threading.Thread(target=_auto, daemon=True).start()

        @bot.message_handler(commands=["notfall"])
        def cmd_notfall(msg):
            if not self._is_owner(msg): return
            self._pending_stop = False
            portfolio.circuit_manual = True
            db.save_portfolio(portfolio)
            self.send("🚨 *NOTFALL-STOP* – /resume zum Fortfahren.")

        @bot.message_handler(commands=["resume"])
        def cmd_resume(msg):
            if not self._is_owner(msg): return
            if portfolio.circuit_total:
                self.send("⚠️ Gesamt-Verlust-Limit aktiv. Bot neu starten nach Review.")
                return
            portfolio.circuit_manual = False
            portfolio.circuit_daily  = False
            db.save_portfolio(portfolio)
            self.send("▶️ *Bot fortgesetzt.*")

        @bot.message_handler(commands=["pause"])
        def cmd_pause(msg):
            if not self._is_owner(msg): return
            self.paused = not self.paused
            self.send("⏸ *Pausiert*" if self.paused else "▶️ *Fortgesetzt*")

        @bot.message_handler(commands=["ja"])
        def cmd_ja(msg):
            if not self._is_owner(msg): return
            if self._pending_stop:
                self._pending_stop = False
                portfolio.circuit_manual = True
                db.save_portfolio(portfolio)
                self.send("🔴 *Gestoppt.* /resume zum Fortfahren.")
                return
            self._confirm_queue.put(True)
            self.send("✅ Bestätigt.")

        @bot.message_handler(commands=["nein"])
        def cmd_nein(msg):
            if not self._is_owner(msg): return
            if self._pending_stop:
                self._pending_stop = False
                self.send("↩️ Weiter.")
                return
            self._confirm_queue.put(False)
            self.send("❌ Abgelehnt.")

    def request_confirmation_async(self, signal: Signal, size: float,
                                    result_q: queue.Queue):
        def _wait():
            price = signal.market.yes_price if signal.side == "YES" \
                    else signal.market.no_price
            tokens = TokenPnL.tokens_for_size(size, price)
            pot_win = TokenPnL.win_pnl(size, price)
            mins = max(1, cfg.CONFIRM_TIMEOUT_SECS // 60)
            text = (
                f"🔔 *ODDS-EDGE SIGNAL*\n\n"
                f"`{signal.market.question[:70]}`\n\n"
                f"Seite: *{signal.side}*\n"
                f"Einsatz: `${size:.2f}` ({tokens:.1f} Tokens @ {price:.3f})\n"
                f"Edge: `{signal.edge:.1%}` | Fair: `{signal.fair_prob:.1%}`\n"
                f"EV nach Fee: `{signal.ev_after_fees:.2%}`\n"
                f"Pot. Gewinn: `+${pot_win:.2f}`\n\n"
                f"_{signal.reasoning[:120]}_\n\n"
                f"⏳ {mins} Min → /ja oder /nein"
            )
            self.send(text)
            while not self._confirm_queue.empty():
                try: self._confirm_queue.get_nowait()
                except queue.Empty: break
            try:
                approved = self._confirm_queue.get(timeout=cfg.CONFIRM_TIMEOUT_SECS)
            except queue.Empty:
                self.send("⏰ Timeout – Trade abgelehnt.")
                approved = False
            result_q.put(approved)
        threading.Thread(target=_wait, daemon=True).start()

    def send(self, text: str):
        if not self._active or not self._owner:
            log.info(f"[TG] {text[:80]}")
            return
        try:
            self._bot.send_message(self._owner, text, parse_mode="Markdown")
        except Exception as e:
            log.debug(f"TG: {e}")

    def trade_alert(self, signal: Signal, size: float, order_id: str = ""):
        price = signal.market.yes_price if signal.side == "YES" \
                else signal.market.no_price
        tokens = TokenPnL.tokens_for_size(size, price)
        mode   = "PAPER" if cfg.PAPER_TRADING else "LIVE"
        oid    = f"\nOrder: `{order_id[:16]}…`" if order_id else ""
        self.send(
            f"🎯 *{mode}* ODDS-EDGE\n"
            f"`{signal.market.question[:55]}`\n"
            f"{signal.side} {tokens:.1f}T × ${price:.3f} = ${size:.2f}\n"
            f"Edge: {signal.edge:.1%} | EV: {signal.ev_after_fees:.2%}{oid}"
        )

    def circuit_alert(self, reason: str):
        self.send(f"🚨 *CIRCUIT BREAKER*\n`{reason}`")

    def daily_report(self):
        pnl    = portfolio.cash - portfolio.daily_start_cash
        total  = portfolio.cash - portfolio.start_cash
        wr     = db.get_win_rate_last_n(30)
        avg_e  = db.get_avg_edge(30)
        perf   = db.get_strategy_performance()
        odds_p = perf.get("ODDS_EDGE", {})
        self.send(
            f"📋 *Tagesbericht v4.0*\n"
            f"Heute: `{pnl:+.2f}$` | Gesamt: `{total:+.2f}$`\n"
            f"Kapital: `${portfolio.cash:.2f}`\n"
            f"Win-Rate (30): `{wr:.1%}`\n"
            f"Ø Edge: `{avg_e:.1%}`\n"
            f"ODDS-EDGE: {odds_p.get('wins',0)}/{odds_p.get('total',0)} Trades\n"
            f"Odds API Calls: `{portfolio.total_odds_calls}`"
        )

    def health_dashboard(self):
        wr    = db.get_win_rate_last_n(50)
        avg_e = db.get_avg_edge(50)
        pnl   = portfolio.cash - portfolio.start_cash
        odds_ok = "✓" if cfg.ODDS_API_KEY else "⚠️ fehlt"
        health = ("🟢 Gut" if wr > 0.55 and avg_e > 0.05
                  else "🟡 OK" if wr > 0.45
                  else "🔴 Aufmerksamkeit")
        self.send(
            f"🌅 *Guten Morgen – v4.0*\n\n"
            f"Status: *{health}*\n"
            f"Kapital: `${portfolio.cash:.2f}` | PnL: `{pnl:+.2f}$`\n"
            f"Win-Rate: `{wr:.1%}` | Ø Edge: `{avg_e:.1%}`\n"
            f"Odds API: `{odds_ok}`\n\n"
            f"_/help für Befehle_"
        )

telegram = TelegramMonitor()

# ══════════════════════════════════════════════════════════════════
# 19b. POSITION MANAGER (FIX: war komplett nicht vorhanden!)
# ══════════════════════════════════════════════════════════════════

class PositionManager:
    """
    Überwacht offene Positionen und schließt sie bei Markt-Settlement.
    Korrekte PnL-Berechnung für Binary-Token:
      WIN:  size × (1/entry_price - 1)
      LOSS: -size
    """

    _lock = threading.Lock()

    def check_and_settle(self, markets: list):
        """Prüft alle offenen Positionen auf Settlement."""
        with self._lock:
            positions = db.get_open_positions()
        if not positions:
            return

        # condition_id → PolyMarket Map für schnellen Zugriff
        market_map = {m.condition_id: m for m in markets if m.condition_id}

        for pos in positions:
            try:
                self._check_position(pos, market_map)
            except Exception as e:
                log.error(f"PositionManager [{pos.id[:8]}]: {e}")

    @staticmethod
    def _check_position(pos: 'Position', market_map: dict):
        """Prüft eine einzelne Position auf Settlement."""
        if not pos.condition_id:
            # Kein condition_id → anhand des Preises prüfen
            live_m = market_map.get("", None)
            # Fallback: nach market_id in markets suchen
            for cid, m in market_map.items():
                if m.id == pos.market_id:
                    live_m = m
                    break
            if live_m:
                # Wenn ein Preis auf >= 0.99 gestiegen → Settlement erkennbar
                if pos.side == "YES" and live_m.yes_price >= 0.99:
                    _settle_position(pos, won=True)
                    return
                elif pos.side == "NO" and live_m.no_price >= 0.99:
                    _settle_position(pos, won=True)
                    return
                elif live_m.yes_price <= 0.01 or live_m.no_price <= 0.01:
                    # Markt hat sich aufgelöst, unsere Seite verloren
                    won = (pos.side == "YES" and live_m.yes_price >= 0.99) or \
                          (pos.side == "NO" and live_m.no_price >= 0.99)
                    _settle_position(pos, won=won)
            return

        # Normale Settlement-Prüfung über API
        resolved, result = settlement_checker.check_market_resolved(pos.condition_id)
        if not resolved:
            return

        # Ergebnis auswerten
        if result:
            r = result.upper().strip()
            if pos.side == "YES":
                won = r in ("YES", "WIN", "TRUE", "1", "HOME", "CONFIRMED")
            else:
                won = r in ("NO", "LOSS", "FALSE", "0", "AWAY", "REJECTED")
        else:
            # Kein klares Ergebnis → als Verlust werten (konservativ)
            won = False
            log.warning(f"Settlement ohne klares Ergebnis: {pos.question[:40]}")

        _settle_position(pos, won=won)


def _settle_position(pos: 'Position', won: bool):
    """Führt das Settlement einer Position durch."""
    if won:
        pnl     = TokenPnL.win_pnl(pos.size_usdc, pos.entry_price)
        outcome = "WIN"
        # Kapital zurück + Gewinn
        portfolio.cash += pos.size_usdc + pnl
    else:
        pnl     = TokenPnL.loss_pnl(pos.size_usdc)
        outcome = "LOSS"
        # Kapital ist verloren (bereits beim Kauf abgezogen)

    db.update_trade_outcome(pos.market_id, outcome, pnl)
    db.close_position(pos.id, "CLOSED")
    db.strategy_record("ODDS_EDGE", won)
    db.save_portfolio(portfolio)

    icon = "✅" if won else "❌"
    telegram.send(
        f"{icon} *Position geschlossen*\n"
        f"`{pos.question[:55]}`\n\n"
        f"Seite: `{pos.side}` | Einsatz: `${pos.size_usdc:.2f}`\n"
        f"PnL: `{pnl:+.2f}$` | Edge war: `{pos.edge_at_entry:.1%}`\n"
        f"Kapital jetzt: `${portfolio.cash:.2f}`"
    )
    log.info(
        f"Settlement: {outcome} {pos.side} "
        f"${pos.size_usdc:.2f} @ {pos.entry_price:.3f} → "
        f"PnL={pnl:+.2f}$ | Kapital=${portfolio.cash:.2f}"
    )


position_manager = PositionManager()

# ══════════════════════════════════════════════════════════════════
# 20. EXECUTOR
# ══════════════════════════════════════════════════════════════════

class Executor:

    def execute(self, signal: Signal) -> bool:
        ok, reason = circuit.check()
        if not ok:
            if not portfolio.circuit_broken:
                portfolio.circuit_manual = True
                db.save_portfolio(portfolio)
                telegram.circuit_alert(reason)
            return False

        if telegram.paused:
            return False
        if db.strategy_is_disabled(signal.source):
            return False
        if signal.confidence < cfg.MIN_CONFIDENCE:
            return False
        if signal.ev_after_fees < 0:
            log.debug(f"Negativer EV: {signal.ev_after_fees:.2%}")
            return False

        size = KellyCalculator.size_for_edge(
            OddsEdge(
                poly_market = signal.market,
                odds_market = OddsMarket("","","","",""),
                side        = signal.side,
                poly_price  = (signal.market.yes_price if signal.side == "YES"
                               else signal.market.no_price),
                fair_prob   = signal.fair_prob,
                edge        = signal.edge,
            )
        ) if signal.fair_prob > 0 else cfg.MIN_POSITION_USDC

        if size < cfg.MIN_POSITION_USDC:
            return False

        # Beginner-Bestätigung
        if cfg.REQUIRE_TRADE_CONFIRM:
            result_q: queue.Queue = queue.Queue()
            telegram.request_confirmation_async(signal, size, result_q)
            try:
                approved = result_q.get(timeout=cfg.CONFIRM_TIMEOUT_SECS + 5)
            except queue.Empty:
                approved = False
            if not approved:
                return False

        # Trade ausführen
        trade_id = hashlib.sha256(
            f"{signal.market.id}{signal.side}{time.time_ns()}".encode()
        ).hexdigest()[:16]

        price  = (signal.market.yes_price if signal.side == "YES"
                  else signal.market.no_price)
        tokens = TokenPnL.tokens_for_size(size, price)

        trade = Trade(
            id=trade_id, timestamp=_utc_now(),
            market_id=signal.market.id,
            market_question=signal.market.question[:200],
            side=signal.side, size_usdc=round(size, 4),
            entry_price=price, confidence=signal.confidence,
            signal_source=signal.source, paper=cfg.PAPER_TRADING,
            ev_after_fees=signal.ev_after_fees,
            edge_at_entry=signal.edge,
            fair_prob=signal.fair_prob,
            tokens_bought=round(tokens, 6),
            outcome=None,
            reasoning=signal.reasoning[:300],
        )

        if cfg.PAPER_TRADING:
            portfolio.cash -= size
            db.save_position(Position(
                id=trade_id, market_id=signal.market.id,
                condition_id=signal.market.condition_id,
                question=signal.market.question[:200],
                side=signal.side, size_usdc=size,
                entry_price=price, fair_prob=signal.fair_prob,
                edge_at_entry=signal.edge, tokens_bought=tokens,
                opened_at=trade.timestamp, source=signal.source,
                category=signal.market.category, status="OPEN",
            ))
        else:
            # Live-Trading via CLOB
            if not _CLOB_OK or not cfg._POLY_PK:
                log.error("Live-Trading: py-clob-client oder Private Key fehlt")
                telegram.send("⚠️ Live-Trade abgebrochen. CLOB nicht konfiguriert.")
                return False
            # CLOB Order hier implementieren (analog v3.0)
            log.info(f"LIVE Order: {signal.side} ${size:.2f} @ {price:.3f}")

        db.save_trade(trade)
        portfolio.trades_today += 1
        db.save_portfolio(portfolio)
        telegram.trade_alert(signal, size)

        log.info(
            f"✓ {'PAPER' if cfg.PAPER_TRADING else 'LIVE'} ODDS-EDGE "
            f"{signal.side} ${size:.2f} ({tokens:.2f}T @ {price:.3f}) | "
            f"Edge={signal.edge:.1%} Fair={signal.fair_prob:.1%}"
        )
        return True

executor = Executor()

# ══════════════════════════════════════════════════════════════════
# 21. SELF-LEARNING
# ══════════════════════════════════════════════════════════════════

class SelfLearner:

    _SYS = (
        "Quantitativer Trading-Analyst für Sports Odds Arbitrage auf Polymarket. "
        "Analysiere Performance und schlage Parameter-Anpassungen vor. "
        "NUR JSON: {\"analysis\":\"...\",\"adjustments\":{\"PARAM\":value},\"insights\":\"...\"}"
    )
    _ALLOWED = {
        "MIN_EDGE":          (0.03, 0.15),
        "MIN_CONFIDENCE":    (0.50, 0.85),
        "KELLY_FRACTION":    (0.10, 0.40),
        "MAX_POSITION_PCT":  (0.02, 0.12),
        "MAX_DRAWDOWN_DAILY":(0.04, 0.15),
    }

    def should_run(self, last_date) -> bool:
        now = _utc_dt()
        return now.date() > last_date and now.hour == cfg.LEARNING_HOUR_UTC

    def run(self):
        log.info("═══ Self-Learning v4.0 ═══")
        trades = db.get_recent_trades(100)
        perf   = db.get_strategy_performance()
        if len(trades) < 20:
            log.info(f"Learning: {len(trades)}/20 Trades – übersprungen")
            return

        # Odds-spezifische Analyse
        with db._lock:
            cur = db.conn.execute(
                "SELECT AVG(edge), AVG(traded), COUNT(*) "
                "FROM odds_log WHERE timestamp > datetime('now', '-7 days')"
            )
            row = cur.fetchone()
        avg_edge    = row[0] or 0
        trade_rate  = row[1] or 0
        total_opps  = row[2] or 0

        safe = [{k: v for k, v in t.items()
                 if k not in ("market_question","reasoning")}
                for t in trades[:30]]
        prompt = (
            f"Performance:\n{json.dumps(perf, indent=2)}\n\n"
            f"Letzte 30 Trades:\n{json.dumps(safe, indent=2)}\n\n"
            f"Odds-Statistik letzte 7 Tage:\n"
            f"  Ø Edge: {avg_edge:.2%}\n"
            f"  Trade-Rate: {trade_rate:.1%}\n"
            f"  Gesamte Opportunities: {total_opps}\n\n"
            f"Aktuelle Parameter:\n"
            f"  MIN_EDGE={cfg.MIN_EDGE} KELLY={cfg.KELLY_FRACTION}\n"
            "Empfiehlst du Anpassungen?"
        )
        try:
            resp = get_ai().chat.completions.create(
                model=cfg.AI_MODEL, max_tokens=500,
                messages=[
                    {"role": "system", "content": self._SYS},
                    {"role": "user",   "content": prompt},
                ]
            )
            txt = (resp.choices[0].message.content or "").strip()
            s, e = txt.find("{"), txt.rfind("}") + 1
            if s < 0: return
            data     = json.loads(txt[s:e])
            analysis = _sanitize(str(data.get("analysis", "")), 400)
            insights = _sanitize(str(data.get("insights", "")), 400)
            applied  = {}
            for param, val in data.get("adjustments", {}).items():
                if param not in self._ALLOWED: continue
                try:
                    v      = float(val)
                    lo, hi = self._ALLOWED[param]
                    c      = max(lo, min(hi, v))
                    cur_v  = getattr(cfg, param, None)
                    if cur_v is not None and abs(c - cur_v) > 0.001:
                        cfg.safe_set(param, c)
                        applied[param] = f"{cur_v:.4f}→{c:.4f}"
                except Exception:
                    pass
            db.save_learning(f"{analysis}|{insights}", json.dumps(applied))
            log.info(f"Learning abgeschlossen: {applied}")
        except Exception as e:
            log.error(f"Learning: {e}")

learner = SelfLearner()

# ══════════════════════════════════════════════════════════════════
# 22. ORCHESTRATOR
# ══════════════════════════════════════════════════════════════════

_shutdown = threading.Event()

def _on_signal(signum, _):
    log.info(f"Signal {signum} – Shutdown…")
    _shutdown.set()

signal.signal(signal.SIGTERM, _on_signal)
signal.signal(signal.SIGINT,  _on_signal)


class BotOrchestrator:

    def __init__(self):
        self._last_scan       = 0.0
        self._last_settle     = 0.0
        self._last_heartbeat  = 0.0
        self._last_learn            = _utc_dt().date() - timedelta(days=1)
        self._last_health_day: str  = ""
        self._poly_markets: list    = []
        self._scan_count: int       = 0

    def run(self):
        self._banner()
        while not _shutdown.is_set():
            try:
                self._tick()
                _shutdown.wait(timeout=cfg.MAIN_LOOP_SLEEP)
            except Exception as e:
                log.error(f"Loop: {e}", exc_info=True)
                _shutdown.wait(timeout=30)
        self._cleanup()

    def _banner(self):
        odds_ok = "✓ Odds API" if cfg.ODDS_API_KEY else "✗ Odds API fehlt!"
        clob_ok = "✓ CLOB" if _CLOB_OK else "✗ Paper-only"
        log.info("╔══════════════════════════════════════════╗")
        log.info("║  POLYMARKET ODDS ARBITRAGE BOT v4.0      ║")
        log.info(f"║  {odds_ok:<43}║")
        log.info(f"║  {clob_ok:<43}║")
        log.info("╚══════════════════════════════════════════╝")
        mode = "📄 PAPER" if cfg.PAPER_TRADING else "💰 LIVE ⚠️"
        telegram.send(
            f"🤖 *PolyBot v4.0 gestartet*\n\n"
            f"Strategie: *Odds Arbitrage*\n"
            f"Modus: {mode} | {cfg.modus.upper()}\n"
            f"Kapital: `${portfolio.cash:.2f}`\n"
            f"Odds API: `{'✓' if cfg.ODDS_API_KEY else '✗ fehlt!'}`\n"
            f"Min. Edge: `{cfg.MIN_EDGE:.1%}`\n\n"
            f"_/help für Befehle_"
        )
        if not cfg.ODDS_API_KEY:
            telegram.send(
                "⚠️ *ODDS_API_KEY fehlt!*\n\n"
                "Trage den Key in `.env` ein:\n"
                "`ODDS_API_KEY=dein-key`\n\n"
                "Bot läuft, aber findet keine Signale."
            )

    def _tick(self):
        now = time.monotonic()
        reset_daily_state()
        self._daily_health()

        if now - self._last_heartbeat >= cfg.HEARTBEAT_INTERVAL:
            wr = db.get_win_rate_last_n(50)
            ae = db.get_avg_edge(50)
            log.info(
                f"♥ v4.0 | ${portfolio.cash:.2f} | "
                f"{portfolio.trades_today} Trades | WR={wr:.1%} | ØEdge={ae:.1%}"
            )
            self._last_heartbeat = now

        if portfolio.circuit_broken:
            return

        if learner.should_run(self._last_learn):
            learner.run()
            telegram.daily_report()
            self._last_learn = _utc_dt().date()

        if now - self._last_settle >= 300:
            if self._poly_markets:
                position_manager.check_and_settle(self._poly_markets)
            self._last_settle = now

        if now - self._last_scan >= cfg.SCAN_INTERVAL:
            self._full_scan()
            self._last_scan = now

    def _daily_health(self):
        today = _utc_dt().strftime("%Y-%m-%d")
        if today != self._last_health_day and _utc_dt().hour == 8:
            telegram.health_dashboard()
            self._last_health_day = today

    def _full_scan(self):
        self._scan_count += 1
        log.info(f"── Scan #{self._scan_count} │ ${portfolio.cash:.2f} ──")

        # 1. Polymarket-Märkte holen
        fresh = poly_api.fetch_markets(200)
        if not fresh:
            log.warning("Keine Polymarket-Märkte")
            return
        self._poly_markets = fresh

        # 2. Odds-Scanner (Kernstrategie)
        signals = odds_scanner.scan(self._poly_markets)

        # 3. Trades ausführen
        executed = 0
        for sig in signals[:5]:  # Max 5 Trades pro Scan
            if executor.execute(sig):
                executed += 1

        log.info(
            f"Scan #{self._scan_count} fertig: "
            f"{len(signals)} Signale | {executed} Trades"
        )

    def _cleanup(self):
        log.info("Shutdown v4.0…")
        try:
            db.save_portfolio(portfolio)
        except Exception as e:
            log.error(f"Cleanup: {e}")
        telegram.send("⏹ *PolyBot v4.0 gestoppt.*")
        log.info("Fertig.")

# ══════════════════════════════════════════════════════════════════
# 23. ENTRY POINT
# ══════════════════════════════════════════════════════════════════

def main():
    if not cfg.AI_API_KEY:
        log.critical("AI_API_KEY fehlt in .env!")
        sys.exit(1)

    if not cfg.ODDS_API_KEY:
        log.warning("ODDS_API_KEY fehlt – Bot startet, aber ohne Signale!")
        log.warning("Trage ODDS_API_KEY in /home/polybot-v4/.env ein")

    if not cfg.PAPER_TRADING and not _CLOB_OK:
        log.critical("Live-Modus: py-clob-client fehlt! pip install py-clob-client")
        sys.exit(1)

    try:
        get_ai()
        log.info(f"✓ KI bereit: {cfg.KI_ANBIETER} / {cfg.AI_MODEL}")
    except Exception as e:
        log.critical(f"KI-Client: {e}")
        sys.exit(1)

    BotOrchestrator().run()


if __name__ == "__main__":
    main()
