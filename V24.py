import asyncio
import csv
import io
import json
import math
import os
import random
import re
import time
import unicodedata
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import HTMLResponse, Response
from pydantic import BaseModel
from sqlalchemy import Boolean, Column, DateTime, Float, Integer, JSON, String, Text, create_engine, text
from sqlalchemy.orm import Session, declarative_base, sessionmaker

load_dotenv()

# =============================================================================
# 1. CONFIG & DATABASE — FairLine Pro v24.0 REAL-MARKET QUANT ENGINE
#    Real Market Pricing Only (No Phantom Model Odds) + Realistic Cards 1.83 Line
#    + True Top-Down Sharp (+2.0% Line Shop EV) + Spread Frozen in Shadow
#    + Recalibrated Temp Scaling (1.02 FB / 1.00 NBA) + Fixed NBA Home (+2.30 pts)
#    + All-12-League ESPN Referee Accumulator + Zombie Match Sweeper + V24 Epoch Filter
# =============================================================================
DATABASE_URL = os.getenv("DATABASE_URL", "").strip() or "sqlite:///./fairline_v24.db"
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

BALLDONTLIE_API_KEY = os.getenv("BALLDONTLIE_API_KEY", "").strip()
THE_ODDS_API_KEY = os.getenv("THE_ODDS_API_KEY", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
# Exactly 10 bookmakers = ceil(10/10) = 1 credit/market on The Odds API v4 (same cost as 3!)
LINE_SHOP_BOOKMAKERS = os.getenv(
    "LINE_SHOP_BOOKMAKERS",
    "pinnacle,betfair_ex_eu,betfair_ex_uk,onexbet,marathonbet,betsson,unibet_eu,williamhill,matchbook,coolbet"
).strip()
BOOKIE_SHORT_NAMES: Dict[str, str] = {
    "pinnacle": "Pinnacle", "betfair_ex_eu": "Betfair", "betfair_ex_uk": "Betfair UK",
    "onexbet": "1xBet", "marathonbet": "Marathon", "betsson": "Betsson",
    "unibet_eu": "Unibet", "williamhill": "WillHill", "matchbook": "Matchbook", "coolbet": "Coolbet",
}
SHARP_INTERVAL_MIN_RAW = os.getenv("SHARP_INTERVAL_MIN", "").strip()
SHARP_INTERVAL_MIN = max(10, int(SHARP_INTERVAL_MIN_RAW)) if SHARP_INTERVAL_MIN_RAW.isdigit() else 360
SHARP_COOLDOWN_SEC = SHARP_INTERVAL_MIN * 60  # Default 6h (12h Eco <150 cr, 2h Pro >600 cr); override via SHARP_INTERVAL_MIN
SHARP_ECO_THRESHOLD = 150
SHARP_PRO_THRESHOLD = 600
SHARP_MANUAL_GUARD_SEC = 120
SHARP_MARKETS = os.getenv("SHARP_MARKETS", "h2h,spreads,totals").strip() or "h2h,spreads,totals"
MIN_SHARP_ODD = 1.53  # Ensures >= 1.50 after typical -1.5%..-2.5% Adjarabet margin
MAX_PROMO_ODD = 2.40
MAX_WIDE_ODD = 3.00
STAKE_AMD_TIER1 = 150000
STAKE_AMD_TIER2 = 100000

# --- QUANT v24 RISK & ENGINE CONTROLS ---
AUTO_ADJUST_PARAMS_PER_MATCH = False   # Overfitting guard: freeze per-match weight mutation
MAX_DAILY_LIVE_BETS = 15               # Quality cap instead of 50 noisy bets/day
BOOKIE_MARGIN_BUFFER = 0.025           # Adjarabet ~2.5% margin
MIN_PURE_EDGE = 0.025                  # Min pure edge -> 5.0% total required EV
MIN_SHARP_TOPDOWN_EV = 2.0             # Sharp Live requires >= +2.0% real Line Shop EV over Pinnacle/BF (or active Steam)
REALISTIC_CARDS_BOOK_ODD = 1.83        # Standard two-way bookmaker market price on main O/U yellow cards line
MAX_EV_CAP = 0.14                      # Anti-noise cap (>14% usually injury/trap)
KELLY_MULTIPLIER = 0.25                # Quarter Kelly
MAX_KELLY_PCT = 0.02                   # Max 2.0% bankroll per bet
STALE_DROP_PCT = 0.025                 # Reject sharp pick if odds already dropped >2.5%
ZOMBIE_MATCH_HOURS = 30.0              # Auto-archive unsettled matches >30h past kickoff
ZOMBIE_BET_VOID_HOURS = 48.0           # Void orphan open bets >48h past kickoff
NB_CARDS_DISPERSION_R = 6.0            # Negative Binomial dispersion for yellow cards
NB_CORNERS_DISPERSION_R = 10.0         # Negative Binomial dispersion for corners
TEMP_SCALE_FOOTBALL = 1.02             # Recalibrated (was 1.15 -> caused +6.4%..+7.5% underconfidence)
TEMP_SCALE_NBA = 1.00                  # Recalibrated (was 1.10)
TARGET_NBA_HOME_PTS = 2.30             # Modern NBA true home court advantage (repairs stuck 1.38 from V21)
CURRENT_MODEL_VERSION = "v24"
MARKET_MODES: Dict[str, str] = {
    "nba_ml": "live",
    "nba_spread": "shadow",            # Frozen in Shadow (-10.3% Adjarabet loss in v23 audit)
    "nba_total": "live",
    "football_cards": "live",
    "football_total": "live",
    "tennis_side": "live",
    "football_side": "shadow",         # Frozen in Shadow Mode until RPS < Pinnacle RPS
    "football_corners": "shadow",      # Tracked in Shadow Mode
}
CIRCUIT_BREAKER_MIN_BETS = 25
CIRCUIT_BREAKER_ROI_FLOOR = -12.0      # Auto-pause Live bets if trailing 30-bet Live ROI < -12%
CIRCUIT_BREAKER_CLV_FLOOR = -2.0       # Auto-pause Live bets if trailing 20-bet CLV (n>=15) < -2.0%

# High-intensity football derbies across all 9 tracked leagues (normalized team pairs)
DERBY_PAIRS = {
    frozenset(("arsenal", "tottenham hotspur")),
    frozenset(("arsenal", "chelsea")),
    frozenset(("manchester city", "manchester united")),
    frozenset(("liverpool", "everton")),
    frozenset(("liverpool", "manchester united")),
    frozenset(("newcastle united", "sunderland")),
    frozenset(("real madrid", "barcelona")),
    frozenset(("real madrid", "atletico madrid")),
    frozenset(("sevilla", "real betis")),
    frozenset(("athletic club", "real sociedad")),
    frozenset(("barcelona", "espanyol")),
    frozenset(("internazionale", "milan")),
    frozenset(("internazionale", "juventus")),
    frozenset(("roma", "lazio")),
    frozenset(("juventus", "torino")),
    frozenset(("napoli", "juventus")),
    frozenset(("bayern munich", "borussia dortmund")),
    frozenset(("borussia dortmund", "schalke 04")),
    frozenset(("paris saint germain", "olympique marseille")),
    frozenset(("olympique lyonnais", "saint etienne")),
    frozenset(("ajax amsterdam", "feyenoord rotterdam")),
    frozenset(("ajax amsterdam", "psv eindhoven")),
    frozenset(("benfica", "sporting cp")),
    frozenset(("benfica", "porto")),
    frozenset(("porto", "sporting cp")),
    frozenset(("galatasaray", "fenerbahce")),
    frozenset(("galatasaray", "besiktas")),
    frozenset(("fenerbahce", "besiktas")),
    frozenset(("club brugge", "anderlecht")),
    frozenset(("anderlecht", "standard liege")),
    frozenset(("club brugge", "cercle brugge")),
}

# NBA EPM-calibrated point-spread impact weights (normalized lowercase full name -> spread pts value)
NBA_STAR_EPM: Dict[str, float] = {
    # Tier 1: MVP / Franchise Engines (4.5 - 6.0 pts)
    "nikola jokic": 6.0, "shai gilgeous alexander": 5.8, "giannis antetokounmpo": 5.6,
    "luka doncic": 5.5, "jayson tatum": 5.0, "joel embiid": 5.2, "victor wembanyama": 5.0,
    "anthony davis": 4.8, "stephen curry": 4.7, "kevin durant": 4.6, "anthony edwards": 4.6,
    "lebron james": 4.4, "donovan mitchell": 4.5, "jalen brunson": 4.4, "devin booker": 4.2,
    "tyrese haliburton": 4.2, "kawhi leonard": 4.5, "jimmy butler": 4.2, "ja morant": 4.2,
    # Tier 2: All-Star / Primary Hubs (2.8 - 4.1 pts)
    "jaylen brown": 3.8, "karl anthony towns": 3.8, "damian lillard": 3.7, "kyrie irving": 3.7,
    "paolo banchero": 3.7, "franz wagner": 3.6, "trae young": 3.6, "de aaron fox": 3.6,
    "domantas sabonis": 3.7, "bam adebayo": 3.6, "pascal siakam": 3.4, "cade cunningham": 3.6,
    "alperen sengun": 3.5, "jalen williams": 3.6, "chet holmgren": 3.7, "evan mobley": 3.5,
    "darius garland": 3.3, "jarrett allen": 3.2, "derrick white": 3.3, "jrue holiday": 3.0,
    "kristaps porzingis": 3.2, "james harden": 3.5, "paul george": 3.3, "tyrese maxey": 3.6,
    "zion williamson": 3.8, "brandon ingram": 3.0, "jaren jackson jr": 3.4, "desmond bane": 3.0,
    "lauri markkanen": 3.3, "lamelo ball": 3.5, "scottie barnes": 3.4, "jamal murray": 3.3,
    "aaron gordon": 2.9, "rudy gobert": 3.3, "julius randle": 3.0, "og anunoby": 3.1,
    "mikal bridges": 2.9, "josh hart": 2.8, "tyler herro": 3.1, "fred vanvleet": 3.0,
    "amen thompson": 3.0, "jalen green": 2.9, "cooper flagg": 3.5,
    # Tier 3: High-Impact Starters (1.8 - 2.7 pts)
    "draymond green": 2.7, "austin reaves": 2.6, "ivica zubac": 2.7, "norman powell": 2.5,
    "michael porter jr": 2.4, "demar derozan": 2.6, "zach lavine": 2.6, "coby white": 2.4,
    "jalen johnson": 3.0, "dyson daniels": 2.6, "jalen suggs": 2.8, "myles turner": 2.5,
    "andrew nembhard": 2.3, "alex caruso": 2.5, "isaiah hartenstein": 2.7, "lu dort": 2.3,
    "herb jones": 2.5, "trey murphy iii": 2.6, "cj mccollum": 2.3, "dejounte murray": 2.6,
    "naz reid": 2.4, "jaden mcdaniels": 2.3, "khris middleton": 2.2, "brook lopez": 2.2,
    "bradley beal": 2.3, "anfernee simons": 2.2, "deni avdija": 2.5, "rj barrett": 2.4,
    "immanuel quickley": 2.4, "brandon miller": 2.5, "miles bridges": 2.3, "cam thomas": 2.3,
    "deandre ayton": 2.2, "jonathan kuminga": 2.2, "tari eason": 2.3, "dillon brooks": 2.1,
}

TOP5_LEAGUES = {"EPL", "LaLiga", "SerieA", "Bundesliga", "Ligue1"}
TIER2_FB_LEAGUES = {"Belgium", "Netherlands", "Portugal", "Turkey"}
FDATA_DOMESTIC_LEAGUES = TOP5_LEAGUES | TIER2_FB_LEAGUES
TIER1_LEAGUES = TOP5_LEAGUES | {"UCL", "UEL", "UECL", "NBA", "ATP", "WTA"}

ODDS_API_SPORT_MAP: Dict[str, str] = {
    "EPL": "soccer_epl",
    "LaLiga": "soccer_spain_la_liga",
    "SerieA": "soccer_italy_serie_a",
    "Bundesliga": "soccer_germany_bundesliga",
    "Ligue1": "soccer_france_ligue_one",
    "UCL": "soccer_uefa_champs_league",
    "UEL": "soccer_uefa_europa_league",
    "UECL": "soccer_uefa_europa_conference_league",
    "Belgium": "soccer_belgium_first_div",
    "Netherlands": "soccer_netherlands_eredivisie",
    "Portugal": "soccer_portugal_primeira_liga",
    "Turkey": "soccer_turkey_super_league",
    "NBA": "basketball_nba",
}

# Verified The Odds API v4 Tennis catalog: ONLY 500, 1000, Grand Slams & Finals (WTA 250 Singapore excluded)
TENNIS_MAJOR_KEYS: Dict[str, str] = {
    "tennis_atp_aus_open_singles": "ATP • Australian Open",
    "tennis_atp_french_open": "ATP • Roland Garros",
    "tennis_atp_wimbledon": "ATP • Wimbledon",
    "tennis_atp_us_open": "ATP • US Open",
    "tennis_atp_finals": "ATP • Finals",
    "tennis_atp_indian_wells": "ATP 1000 • Indian Wells",
    "tennis_atp_miami_open": "ATP 1000 • Miami",
    "tennis_atp_monte_carlo_masters": "ATP 1000 • Monte-Carlo",
    "tennis_atp_madrid_open": "ATP 1000 • Madrid",
    "tennis_atp_italian_open": "ATP 1000 • Rome",
    "tennis_atp_canadian_open": "ATP 1000 • Canada",
    "tennis_atp_cincinnati_open": "ATP 1000 • Cincinnati",
    "tennis_atp_shanghai_masters": "ATP 1000 • Shanghai",
    "tennis_atp_paris_masters": "ATP 1000 • Paris",
    "tennis_atp_barcelona_open": "ATP 500 • Barcelona",
    "tennis_atp_china_open": "ATP 500 • Beijing",
    "tennis_atp_dubai": "ATP 500 • Dubai",
    "tennis_atp_hamburg_open": "ATP 500 • Hamburg",
    "tennis_atp_halle_open": "ATP 500 • Halle",
    "tennis_atp_japan_open": "ATP 500 • Tokyo",
    "tennis_atp_munich": "ATP 500 • Munich",
    "tennis_atp_qatar_open": "ATP 500 • Doha",
    "tennis_atp_queens_club_champ": "ATP 500 • Queen's Club",
    "tennis_atp_swiss_indoors": "ATP 500 • Basel",
    "tennis_atp_vienna_open": "ATP 500 • Vienna",
    "tennis_atp_washington_open": "ATP 500 • Washington",
    "tennis_wta_aus_open_singles": "WTA • Australian Open",
    "tennis_wta_french_open": "WTA • Roland Garros",
    "tennis_wta_wimbledon": "WTA • Wimbledon",
    "tennis_wta_us_open": "WTA • US Open",
    "tennis_wta_finals": "WTA • Finals",
    "tennis_wta_qatar_open": "WTA 1000 • Doha",
    "tennis_wta_dubai": "WTA 1000 • Dubai",
    "tennis_wta_indian_wells": "WTA 1000 • Indian Wells",
    "tennis_wta_miami_open": "WTA 1000 • Miami",
    "tennis_wta_madrid_open": "WTA 1000 • Madrid",
    "tennis_wta_italian_open": "WTA 1000 • Rome",
    "tennis_wta_canadian_open": "WTA 1000 • Canada",
    "tennis_wta_cincinnati_open": "WTA 1000 • Cincinnati",
    "tennis_wta_china_open": "WTA 1000 • Beijing",
    "tennis_wta_wuhan_open": "WTA 1000 • Wuhan",
    "tennis_wta_bad_homburg_open": "WTA 500 • Bad Homburg",
    "tennis_wta_charleston_open": "WTA 500 • Charleston",
    "tennis_wta_german_open": "WTA 500 • Berlin",
    "tennis_wta_guadalajara_open": "WTA 500 • Guadalajara",
    "tennis_wta_monterrey_open": "WTA 500 • Monterrey",
    "tennis_wta_ningbo_open": "WTA 500 • Ningbo",
    "tennis_wta_pan_pacific_open": "WTA 500 • Tokyo",
    "tennis_wta_queens_club_champ": "WTA 500 • Queen's Club",
    "tennis_wta_strasbourg": "WTA 500 • Strasbourg",
    "tennis_wta_stuttgart_open": "WTA 500 • Stuttgart",
    "tennis_wta_washington_open": "WTA 500 • Washington",
}
ANALYST_PIN = os.getenv("ANALYST_PIN", "2026").strip()
YEREVAN_TZ = timezone(timedelta(hours=4))

BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, text/html, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

ESPN_LEAGUES: List[Dict[str, Any]] = [
    {"slug": "uefa.champions", "code": "UCL", "name": "Չեմպիոնների լիգա (UCL)", "avg_goals": 1.48, "home_adv": 1.15, "avg_corners": 9.8, "avg_cards": 4.2},
    {"slug": "uefa.europa", "code": "UEL", "name": "Եվրոպա լիգա (UEL)", "avg_goals": 1.42, "home_adv": 1.16, "avg_corners": 9.6, "avg_cards": 4.5},
    {"slug": "uefa.europa.conf", "code": "UECL", "name": "Կոնֆերենցիաների լիգա (UECL)", "avg_goals": 1.40, "home_adv": 1.17, "avg_corners": 9.4, "avg_cards": 4.4},
    {"slug": "eng.1", "code": "EPL", "name": "Անգլիա • Premier League", "avg_goals": 1.48, "home_adv": 1.13, "avg_corners": 10.4, "avg_cards": 4.3},
    {"slug": "esp.1", "code": "LaLiga", "name": "Իսպանիա • La Liga", "avg_goals": 1.32, "home_adv": 1.18, "avg_corners": 9.3, "avg_cards": 4.8},
    {"slug": "ita.1", "code": "SerieA", "name": "Իտալիա • Serie A", "avg_goals": 1.34, "home_adv": 1.13, "avg_corners": 9.5, "avg_cards": 4.4},
    {"slug": "ger.1", "code": "Bundesliga", "name": "Գերմանիա • Bundesliga", "avg_goals": 1.58, "home_adv": 1.14, "avg_corners": 9.9, "avg_cards": 4.1},
    {"slug": "fra.1", "code": "Ligue1", "name": "Ֆրանսիա • Ligue 1", "avg_goals": 1.38, "home_adv": 1.15, "avg_corners": 9.4, "avg_cards": 4.0},
    {"slug": "ned.1", "code": "Netherlands", "name": "Նիդերլանդներ • Eredivisie", "avg_goals": 1.62, "home_adv": 1.15, "avg_corners": 10.1, "avg_cards": 3.5},
    {"slug": "por.1", "code": "Portugal", "name": "Պորտուգալիա • Primeira Liga", "avg_goals": 1.32, "home_adv": 1.15, "avg_corners": 9.6, "avg_cards": 5.3},
    {"slug": "bel.1", "code": "Belgium", "name": "Բելգիա • Pro League", "avg_goals": 1.46, "home_adv": 1.14, "avg_corners": 9.8, "avg_cards": 4.3},
    {"slug": "tur.1", "code": "Turkey", "name": "Թուրքիա • Süper Lig", "avg_goals": 1.44, "home_adv": 1.16, "avg_corners": 9.5, "avg_cards": 4.7},
]

FDATA_LEAGUES: Dict[str, Dict[str, Any]] = {
    "E0": {"code": "EPL", "name": "Premier League", "avg_goals": 1.48, "home_adv": 1.13},
    "SP1": {"code": "LaLiga", "name": "La Liga", "avg_goals": 1.32, "home_adv": 1.18},
    "I1": {"code": "SerieA", "name": "Serie A", "avg_goals": 1.34, "home_adv": 1.13},
    "D1": {"code": "Bundesliga", "name": "Bundesliga", "avg_goals": 1.58, "home_adv": 1.14},
    "F1": {"code": "Ligue1", "name": "Ligue 1", "avg_goals": 1.38, "home_adv": 1.15},
    "N1": {"code": "Netherlands", "name": "Eredivisie", "avg_goals": 1.62, "home_adv": 1.15},
    "P1": {"code": "Portugal", "name": "Primeira Liga", "avg_goals": 1.32, "home_adv": 1.15},
    "B1": {"code": "Belgium", "name": "Pro League", "avg_goals": 1.46, "home_adv": 1.14},
    "T1": {"code": "Turkey", "name": "Super Lig", "avg_goals": 1.44, "home_adv": 1.16},
}

UNDERSTAT_LEAGUES: List[str] = ["EPL", "La_liga", "Serie_A", "Bundesliga", "Ligue_1"]

TEAM_ALIASES: Dict[str, str] = {
    "man city": "manchester city",
    "man united": "manchester united",
    "man utd": "manchester united",
    "nottm forest": "nottingham forest",
    "nott'm forest": "nottingham forest",
    "wolves": "wolverhampton wanderers",
    "spurs": "tottenham hotspur",
    "tottenham": "tottenham hotspur",
    "newcastle": "newcastle united",
    "west ham": "west ham united",
    "brighton": "brighton hove albion",
    "inter": "internazionale",
    "inter milan": "internazionale",
    "ac milan": "milan",
    "atletico": "atletico madrid",
    "ath madrid": "atletico madrid",
    "ath bilbao": "athletic club",
    "athletic bilbao": "athletic club",
    "betis": "real betis",
    "sociedad": "real sociedad",
    "espanol": "espanyol",
    "vallecano": "rayo vallecano",
    "bayern": "bayern munich",
    "bayern munchen": "bayern munich",
    "dortmund": "borussia dortmund",
    "m'gladbach": "borussia monchengladbach",
    "leverkusen": "bayer leverkusen",
    "ein frankfurt": "eintracht frankfurt",
    "rb leipzig": "leipzig",
    "paris sg": "paris saint germain",
    "psg": "paris saint germain",
    "marseille": "olympique marseille",
    "lyon": "olympique lyonnais",
    "st etienne": "saint etienne",
    # Netherlands / Portugal / Belgium / Turkey
    "psv": "psv eindhoven",
    "az": "az alkmaar",
    "ajax": "ajax amsterdam",
    "feyenoord": "feyenoord rotterdam",
    "twente": "twente enschede",
    "sparta rotterdam": "sparta rotterdam",
    "pec zwolle": "zwolle",
    "nec": "nec nijmegen",
    "nac breda": "nac breda",
    "for sittard": "fortuna sittard",
    "go ahead eagles": "go ahead eagles",
    "heracles": "heracles almelo",
    "rkc waalwijk": "waalwijk",
    "sporting lisbon": "sporting cp",
    "sporting": "sporting cp",
    "sporting clube de portugal": "sporting cp",
    "sl benfica": "benfica",
    "sp braga": "braga",
    "sporting braga": "braga",
    "guimaraes": "vitoria guimaraes",
    "vitoria de guimaraes": "vitoria guimaraes",
    "vitoria": "vitoria guimaraes",
    "estoril": "estoril praia",
    "estrela": "estrela amadora",
    "estrela da amadora": "estrela amadora",
    "union st gilloise": "union saint gilloise",
    "royale union saint gilloise": "union saint gilloise",
    "union sg": "union saint gilloise",
    "club brugge kv": "club brugge",
    "cercle brugge ksv": "cercle brugge",
    "st truiden": "sint truiden",
    "st truidense": "sint truiden",
    "st truidense vv": "sint truiden",
    "standard": "standard liege",
    "standard de liege": "standard liege",
    "antwerp": "royal antwerp",
    "rsc anderlecht": "anderlecht",
    "krc genk": "genk",
    "kaa gent": "gent",
    "kv mechelen": "mechelen",
    "kv kortrijk": "kortrijk",
    "kvc westerlo": "westerlo",
    "oh leuven": "oud heverlee leuven",
    "charleroi": "sporting charleroi",
    "fcv dender eh": "dender",
    "fcv dender": "dender",
    "besiktas jk": "besiktas",
    "buyuksehyr": "istanbul basaksehir",
    "basaksehir": "istanbul basaksehir",
    "adana demirspor": "adana demirspor",
    "gaziantep fk": "gaziantep",
    "gaziantep": "gaziantep",
    "eyupspor": "eyupspor",
    "karagumruk": "fatih karagumruk",
    "sp lisbon": "sporting cp",
    "st gilloise": "union saint gilloise",
    "g a eagles": "go ahead eagles",
    "ad demirspor": "adana demirspor",
    "goztep": "goztepe",
    "caykur rizespor": "rizespor",
    "dender eh": "dender",
    "beerschot va": "beerschot",
    "excelsior rotterdam": "excelsior",
    "bodrum": "bodrumspor",
}

connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

CACHE: Dict[str, Any] = {"matches_payload": None, "matches_ts": 0.0}
SYNC_LOCK: Optional[asyncio.Lock] = None
SYNC_META: Dict[str, Any] = {
    "last_sync": "Թարմացվում է...",
    "nba_http": "—",
    "espn_ok": 0,
    "espn_total": len(ESPN_LEAGUES),
    "espn_diag": "—",
    "fdata_teams": 0,
    "fdata_season": "—",
    "fdata_prior": "—",
    "fdata_diag": "—",
    "understat_teams": 0,
    "auto_settled": 0,
    "sharp_matched": 0,
    "sharp_remaining": "—",
    "sharp_last_ts": 0.0,
    "sharp_status": "անջատված",
    "sharp_eco": False,
    "sharp_mode": "6ժ",
    "sharp_last_info": "",
    "tennis_active": 0,
    "league_edge_map": {},
    "fdata_referees": 0,
    "tg_enabled": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
    "tg_sent_count": 0,
    "circuit_breaker": False,
    "circuit_breaker_reason": "",
    "line_shop_books": len([b for b in LINE_SHOP_BOOKMAKERS.split(",") if b.strip()]),
}

def _refresh_league_edge_map(by_league: List[Dict[str, Any]]):
    emap: Dict[str, Dict[str, Any]] = {}
    for row in (by_league or []):
        lg = row.get("league")
        if not lg:
            continue
        ev_roi = float(row.get("ev_roi_pct") or 0.0)
        ou_roi = float(row.get("ou_roi_pct") or 0.0)
        emap[lg] = {
            "allow_1x2": ev_roi >= -5.0,
            "boost_1x2": ev_roi >= 5.0,
            "ou_priority": ou_roi >= 0.0,
            "ev_roi": ev_roi,
            "ou_roi": ou_roi,
        }
    SYNC_META["league_edge_map"] = emap
FDATA_TEAM_STATS: Dict[str, Dict[str, Any]] = {}
FDATA_REF_STATS: Dict[str, Dict[str, Any]] = {}
UNDERSTAT_STATS: Dict[str, Dict[str, Any]] = {}


class MatchRecord(Base):
    __tablename__ = "matches"
    id = Column(String(64), primary_key=True, index=True)
    external_id = Column(String(64), index=True, nullable=True)
    sport = Column(String(20), index=True)
    league = Column(String(32), index=True)
    league_label = Column(String(120))
    kickoff_time = Column(String(40))
    home_team = Column(String(120))
    away_team = Column(String(120))
    league_avg_goals = Column(Float, default=1.45)
    home_npxg = Column(Float, default=1.50)
    home_xga = Column(Float, default=1.15)
    away_npxg = Column(Float, default=1.40)
    away_xga = Column(Float, default=1.20)
    home_ortg = Column(Float, default=115.0)
    home_drtg = Column(Float, default=114.0)
    home_pace = Column(Float, default=99.5)
    away_ortg = Column(Float, default=114.0)
    away_drtg = Column(Float, default=114.0)
    away_pace = Column(Float, default=99.5)
    home_lineup = Column(Float, default=0.0)
    away_lineup = Column(Float, default=0.0)
    home_rest = Column(Float, default=0.0)
    away_rest = Column(Float, default=0.0)
    motivation = Column(Float, default=0.3)
    closing_1 = Column(Float, nullable=True)
    closing_x = Column(Float, nullable=True)
    closing_2 = Column(Float, nullable=True)
    players = Column(JSON, default=list)
    notes = Column(JSON, default=list)
    extra_metrics = Column(JSON, default=dict)
    settled = Column(Boolean, default=False)
    actual_home_score = Column(Integer, nullable=True)
    actual_away_score = Column(Integer, nullable=True)
    actual_home_metric = Column(Float, nullable=True)
    actual_away_metric = Column(Float, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)


class ModelWeights(Base):
    __tablename__ = "model_weights"
    id = Column(Integer, primary_key=True, default=1)
    football_home_adv = Column(Float, default=1.14)
    dixon_coles_rho = Column(Float, default=-0.085)
    fatigue_impact = Column(Float, default=0.045)
    lineup_impact_scale = Column(Float, default=0.14)
    first_half_goal_share = Column(Float, default=0.44)
    nba_home_pts = Column(Float, default=2.30)
    nba_b2b_penalty = Column(Float, default=2.10)
    nba_margin_sigma = Column(Float, default=11.8)
    nba_total_sigma = Column(Float, default=16.4)
    version = Column(Float, default=11.0)
    previous_snapshot = Column(JSON, nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class CalibrationLog(Base):
    __tablename__ = "calibration_logs"
    id = Column(Integer, primary_key=True, autoincrement=True)
    match_id = Column(String(64), index=True)
    sport = Column(String(20), index=True, default="football")
    league = Column(String(32), index=True, default="EPL")
    match_label = Column(String(180))
    pred_summary = Column(String(255))
    actual_summary = Column(String(255))
    rps_score = Column(Float, default=0.0)
    brier_score = Column(Float)
    log_loss = Column(Float)
    clv_pct = Column(Float, nullable=True)
    verdict_type = Column(String(32))
    verdict_text = Column(String(180))
    adjustments = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)


class BacktestRun(Base):
    __tablename__ = "backtest_runs"
    id = Column(Integer, primary_key=True, autoincrement=True)
    season_label = Column(String(32))
    total_matches = Column(Integer, default=0)
    model_rps = Column(Float, default=0.0)
    pinnacle_rps = Column(Float, default=0.0)
    avg_clv_pct = Column(Float, default=0.0)
    ev_bets = Column(Integer, default=0)
    ev_roi_pct = Column(Float, default=0.0)
    by_league = Column(JSON, default=list)
    market_breakdown = Column(JSON, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow)


class BetRecord(Base):
    __tablename__ = "bet_records"
    id = Column(Integer, primary_key=True, autoincrement=True)
    match_id = Column(String(64), index=True)
    sport = Column(String(20), index=True)
    league = Column(String(32), index=True)
    match_label = Column(String(180))
    market_label = Column(String(120))
    pick_code = Column(String(32), default="CUSTOM")
    fair_odd = Column(Float, default=2.0)
    book_odd = Column(Float, default=2.0)
    ev_pct = Column(Float, default=0.0)
    stake = Column(Float, default=1.0)
    status = Column(String(16), default="open")
    profit = Column(Float, default=0.0)
    is_auto = Column(Boolean, default=False)
    source_tag = Column(String(24), default="MODEL")
    mode = Column(String(16), default="live")
    kelly_pct = Column(Float, default=0.0)
    model_version = Column(String(16), default="v24")
    closing_odd = Column(Float, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)


class AppState(Base):
    __tablename__ = "app_state"
    key = Column(String(64), primary_key=True)
    value = Column(JSON, nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


def _load_sharp_state(db: Session) -> Dict[str, Any]:
    row = db.query(AppState).filter(AppState.key == "sharp_state").first()
    return dict(row.value or {}) if (row and row.value) else {}


def _save_sharp_state(db: Session, patch: Dict[str, Any]):
    row = db.query(AppState).filter(AppState.key == "sharp_state").first()
    cur = dict(row.value or {}) if (row and row.value) else {}
    cur.update(patch)
    if row:
        row.value = cur
        row.updated_at = datetime.utcnow()
    else:
        db.add(AppState(key="sharp_state", value=cur))
    db.commit()


def _parse_kickoff_hours(kickoff_str: str, now_yvn: datetime) -> Optional[float]:
    m_re = re.search(r"(\d{1,2})\.(\d{1,2}).*?(\d{1,2}):(\d{2})", kickoff_str or "")
    if not m_re:
        return None
    try:
        dd, mm, hh, mi = int(m_re.group(1)), int(m_re.group(2)), int(m_re.group(3)), int(m_re.group(4))
        yr = now_yvn.year
        if mm == 1 and now_yvn.month == 12:
            yr += 1
        elif mm == 12 and now_yvn.month == 1:
            yr -= 1
        kdt = datetime(yr, mm, dd, hh, mi, tzinfo=YEREVAN_TZ)
        return (kdt - now_yvn).total_seconds() / 3600.0
    except Exception:
        return None


def _settle_handicap_half(diff_with_line: float, stake: float, book_odd: float) -> Tuple[str, float]:
    def _leg(v: float) -> float:
        if abs(v) < 0.001:
            return 0.0
        return (book_odd - 1.0) if v > 0 else -1.0
    frac = abs(diff_with_line) % 0.5
    if abs(frac - 0.25) < 0.01:
        r = 0.5 * (_leg(diff_with_line - 0.25) + _leg(diff_with_line + 0.25))
    else:
        r = _leg(diff_with_line)
    profit = round(stake * r, 2)
    if abs(profit) < 0.01:
        return "void", 0.0
    return ("won" if profit > 0 else "lost"), profit


def _market_group_label(pick_code: str) -> str:
    c = (pick_code or "").upper()
    if c.startswith("CRD_"):
        return "Քարտեր"
    if c.startswith(("COR_", "CRN_")):
        return "Անկյունայիններ"
    if c.startswith(("SP_", "NBA_SP_", "AH_")):
        return "Ֆորա / Spread"
    if c.startswith(("TOT_", "NBA_O_", "NBA_U_", "O2", "U2")):
        return "Տոտալ O/U"
    if c in ("1", "X", "2", "1X", "X2"):
        return "1X2 / ML"
    return "Այլ"


def _slot_for_code(pick_code: str) -> str:
    c = (pick_code or "").upper()
    if c.startswith(("CRD_", "COR_", "CRN_")):
        return "SPECIAL"
    if c.startswith(("TOT_", "NBA_O_", "NBA_U_", "O2", "U2")):
        return "TOTAL"
    if c in ("1", "X", "2", "1X", "X2") or c.startswith(("SP_", "NBA_SP_", "AH_")):
        return "SIDE"
    return "OTHER"


def _amd_stake_for_league(league: str) -> int:
    return STAKE_AMD_TIER1 if (league or "") in TIER1_LEAGUES else STAKE_AMD_TIER2


def _mode_for_bet(sport: str, pick_code: str) -> str:
    """Determines whether a pick runs in 'live' or 'shadow' mode (ALL Spreads & Football 1X2 frozen in shadow)."""
    c = (pick_code or "").upper()
    if c.startswith(("SP_", "NBA_SP_", "AH_")):
        return "shadow"
    if sport == "tennis":
        return MARKET_MODES.get("tennis_side", "live")
    if sport == "nba":
        if _slot_for_code(c) == "TOTAL":
            return MARKET_MODES.get("nba_total", "live")
        return MARKET_MODES.get("nba_ml", "live")
    # Football
    if c.startswith("CRD_"):
        return MARKET_MODES.get("football_cards", "live")
    if c.startswith(("COR_", "CRN_")):
        return MARKET_MODES.get("football_corners", "shadow")
    if _slot_for_code(c) == "TOTAL":
        return MARKET_MODES.get("football_total", "live")
    return MARKET_MODES.get("football_side", "shadow")


def _market_price_for_pick(sh: Optional[Dict[str, Any]], pick_code: str) -> Optional[Dict[str, Any]]:
    """
    Returns real market pricing for a pick_code from 10-book Line Shopping or Sharp Pinnacle/Betfair.
    Returns None if NO real market quote exists (prevents phantom model-only ROI).
    """
    if not sh:
        return None
    c = (pick_code or "").upper()
    best_lines = sh.get("best_lines") or {}
    # Map pick_code to best_lines key with exact line verification
    bl_key: Optional[str] = None
    if c in ("1", "X", "2"):
        bl_key = c
    elif c in ("O2.5", "O25"):
        bl_key = "O2.5"
    elif c in ("U2.5", "U25"):
        bl_key = "U2.5"
    else:
        sp_l = sh.get("sp_line")
        tl = sh.get("tot_line")
        if sp_l is not None and c.startswith(("SP_H_", "NBA_SP_H_", "AH_H_")):
            ln = _safe_float(c.split("_")[-1])
            if ln is not None and abs(ln - float(sp_l)) < 0.01:
                bl_key = "SP_H"
        elif sp_l is not None and c.startswith(("SP_A_", "NBA_SP_A_", "AH_A_")):
            ln = _safe_float(c.split("_")[-1])
            if ln is not None and abs(ln - (-float(sp_l))) < 0.01:
                bl_key = "SP_A"
        elif tl is not None and c.startswith(("TOT_O_", "NBA_O_")):
            ln = _safe_float(c.split("_")[-1])
            if ln is not None and abs(ln - float(tl)) < 0.01:
                bl_key = "TOT_O"
        elif tl is not None and c.startswith(("TOT_U_", "NBA_U_")):
            ln = _safe_float(c.split("_")[-1])
            if ln is not None and abs(ln - float(tl)) < 0.01:
                bl_key = "TOT_U"

    if bl_key and bl_key in best_lines:
        bl = best_lines[bl_key]
        if bl.get("odd") and float(bl["odd"]) > 1.05:
            return {
                "book_odd": round(float(bl["odd"]), 2),
                "book_name": bl.get("book") or "Market",
                "sharp_fair": round(float(bl.get("fair") or bl["odd"]), 2),
                "topdown_ev_pct": round(float(bl.get("ev_pct") or 0.0), 2),
                "from_line_shop": True,
            }

    sh_nv = _sharp_odd_for_code(sh, c)
    if sh_nv and sh_nv > 1.02:
        return {
            "book_odd": round(float(sh_nv), 2),
            "book_name": sh.get("source") or "Sharp",
            "sharp_fair": round(float(sh_nv), 2),
            "topdown_ev_pct": 0.0,
            "from_line_shop": False,
        }
    return None


def _calibrate_and_blend(
    raw_prob: float,
    sharp_prob: Optional[float] = None,
    alpha: float = 0.25,
    temperature: float = 1.15,
) -> float:
    """Temperature Scaling + Bayesian Market Blending against Sharp no-vig probability."""
    p = max(1e-5, min(1.0 - 1e-5, float(raw_prob)))
    logit = math.log(p / (1.0 - p))
    cal_p = 1.0 / (1.0 + math.exp(-logit / max(0.5, temperature)))
    if sharp_prob is None or sharp_prob <= 0.01 or sharp_prob >= 0.99:
        return cal_p
    return max(0.01, min(0.99, alpha * cal_p + (1.0 - alpha) * sharp_prob))


def _calc_quarter_kelly_pct(prob: float, dec_odd: float) -> float:
    if dec_odd <= 1.01 or prob <= 0.01:
        return 0.0
    b = dec_odd - 1.0
    fk = ((prob * dec_odd) - 1.0) / b
    return round(max(0.0, min(MAX_KELLY_PCT, fk * KELLY_MULTIPLIER)) * 100.0, 2)


def _norm_ref(name: str) -> str:
    raw = (name or "").lower().translate(str.maketrans({"ı": "i", "ł": "l", "ø": "o", "đ": "d", "ß": "ss"}))
    raw = unicodedata.normalize("NFKD", raw).encode("ascii", "ignore").decode("ascii")
    s = re.sub(r"[^a-z\s]", " ", raw)
    parts = s.split()
    if not parts:
        return ""
    if len(parts) >= 2:
        return f"{parts[0][0]} {parts[-1]}"
    return parts[-1]


def _lookup_ref_index(ref_name: Optional[str]) -> Tuple[float, Optional[str]]:
    if not ref_name:
        return 1.0, None
    rk = _norm_ref(ref_name)
    if not rk:
        return 1.0, None
    hit = FDATA_REF_STATS.get(rk)
    if hit:
        return float(hit["ref_index"]), hit["name"]
    # Fallback surname-only match if unique
    surname = rk.split()[-1]
    cands = [v for k, v in FDATA_REF_STATS.items() if k.split()[-1] == surname]
    if len(cands) == 1:
        return float(cands[0]["ref_index"]), cands[0]["name"]
    return 1.0, ref_name


def _is_derby_match(home_raw: str, away_raw: str) -> bool:
    hk = norm_team(home_raw.replace(" (Տ)", ""))
    ak = norm_team(away_raw.replace(" (Հ)", ""))
    return frozenset((hk, ak)) in DERBY_PAIRS


def _cards_context_multiplier(lam_h: float, lam_a: float, is_derby: bool = False, ref_index: float = 1.0) -> Tuple[float, List[str]]:
    """
    Cards v2 Engine multiplier:
    - Tight Spread competitiveness (|lam_h - lam_a| <= 0.35 -> +10% late tactical fouls; blowout >= 1.35 -> -9%)
    - High-intensity Derby (+14%)
    - Bayesian-smoothed Referee Index (clamped 0.82..1.24)
    """
    tags: List[str] = []
    mult = 1.0
    diff = abs(lam_h - lam_a)
    if diff <= 0.35:
        mult *= 1.10
        tags.append("Լարված խաղ ×1.10")
    elif diff <= 0.65:
        mult *= 1.04
        tags.append("Հավասար խաղ ×1.04")
    elif diff >= 1.35:
        mult *= 0.91
        tags.append("Անհավասար ×0.91")
    if is_derby:
        mult *= 1.14
        tags.append("🔥 Դերբի ×1.14")
    ri = max(0.82, min(1.24, float(ref_index or 1.0)))
    if abs(ri - 1.0) >= 0.02:
        mult *= ri
        tags.append(f"Մրցավար ×{ri:.2f}")
    return max(0.78, min(1.36, mult)), tags


def _nba_player_epm(name: str) -> float:
    np_name = _norm_player(name)
    if np_name in NBA_STAR_EPM:
        return NBA_STAR_EPM[np_name]
    parts = np_name.split()
    if len(parts) >= 2:
        # Match first initial + last name for accented/hyphenated variations
        fi, ln = parts[0][0], parts[-1]
        for k, v in NBA_STAR_EPM.items():
            kp = k.split()
            if len(kp) >= 2 and kp[-1] == ln and kp[0][0] == fi:
                return v
    return 0.7  # Standard rotation player baseline


def _nba_injury_profile(players: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Calculates EPM-weighted missing spread points per side:
    Out/Suspended = 100%, Doubtful = 70%, Questionable/GTD = 25%.
    """
    h_imp = a_imp = 0.0
    h_q_imp = a_q_imp = 0.0
    h_out = a_out = 0
    missing_stars: List[Dict[str, Any]] = []
    for pl in (players or []):
        st = str(pl.get("status") or "").lower()
        name = str(pl.get("name") or "")
        side = pl.get("side")
        epm = _nba_player_epm(name)
        w_st = 0.0
        is_q = False
        if any(k in st for k in ("out", "suspended")):
            w_st = 1.0
        elif "doubtful" in st:
            w_st = 0.70
        elif any(k in st for k in ("questionable", "day-to-day", "gtd")):
            w_st = 0.25
            is_q = True
        if w_st <= 0.0:
            continue
        pts = epm * w_st
        if side == "home":
            h_imp += pts
            if w_st >= 0.7:
                h_out += 1
            if is_q:
                h_q_imp += epm
        elif side == "away":
            a_imp += pts
            if w_st >= 0.7:
                a_out += 1
            if is_q:
                a_q_imp += epm
        if epm >= 3.2 and w_st >= 0.7:
            missing_stars.append({"name": name, "team": pl.get("team", ""), "side": side, "epm": epm, "status": pl.get("status", "Out")})
    return {
        "home_impact": round(min(7.5, h_imp), 2),
        "away_impact": round(min(7.5, a_imp), 2),
        "home_q_impact": round(h_q_imp, 2),
        "away_q_impact": round(a_q_imp, 2),
        "home_out_cnt": h_out,
        "away_out_cnt": a_out,
        "missing_stars": missing_stars,
    }


def _nba_out_counts(m: MatchRecord) -> Tuple[int, int]:
    prof = _nba_injury_profile(m.players or [])
    return prof["home_out_cnt"], prof["away_out_cnt"]


def _clv_significance(clvs: List[float]) -> Dict[str, Any]:
    """One-sided Student-t / normal test for H1: mean(CLV) > 0 (proves true edge vs luck)."""
    n = len(clvs)
    if n < 5:
        return {"n": n, "mean": round(sum(clvs) / n, 2) if n else None, "t_stat": None, "p_value": None, "verdict": "Քիչ տվյալ (<5 CLV)"}
    mean_v = sum(clvs) / n
    var = sum((x - mean_v) ** 2 for x in clvs) / max(1, n - 1)
    sd = math.sqrt(max(1e-9, var))
    se = sd / math.sqrt(n)
    t_val = mean_v / max(1e-9, se)
    # Cornish-Fisher / df-adjusted normal conversion for accurate pure-Python Student-t tail p-value
    df = max(1, n - 1)
    z_eq = t_val * (1.0 - 1.0 / (4.0 * df)) / math.sqrt(1.0 + (t_val * t_val) / (2.0 * df))
    p_one_sided = 0.5 * math.erfc(z_eq / math.sqrt(2.0))
    p_one_sided = max(0.0001, min(0.9999, p_one_sided))
    if mean_v > 0 and p_one_sided < 0.05 and n >= 20:
        verdict = "🟢 Ապացուցված առավելություն (p<0.05)"
    elif mean_v > 0 and p_one_sided < 0.15 and n >= 10:
        verdict = "🟡 Խոստումնալից (հավաքիր ավելի շատ խաղ)"
    elif mean_v < -1.0 and n >= 15:
        verdict = "🔴 Բացասական CLV — ստուգիր ուշացումը"
    else:
        verdict = "⚪ Վիճակագրորեն դեռ չեզոք է"
    return {
        "n": n,
        "mean": round(mean_v, 2),
        "std": round(sd, 2),
        "t_stat": round(t_val, 2),
        "p_value": round(p_one_sided, 4),
        "verdict": verdict,
    }


def _drawdown_and_monte_carlo(settled: List[BetRecord], horizon: int = 200, sims: int = 400) -> Dict[str, Any]:
    """Computes realized max drawdown + seeded Monte Carlo 95% worst-case drawdown over next 200 bets."""
    ordered = sorted(settled, key=lambda b: b.id)
    eq = peak = max_dd = cur_dd = 0.0
    for b in ordered:
        unit_pnl = float(b.profit) / max(1.0, float(b.stake))
        eq += unit_pnl
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd
    cur_dd = max(0.0, peak - eq)

    n = len(ordered)
    if n < 10:
        return {
            "cur_dd_u": round(cur_dd, 2), "max_dd_u": round(max_dd, 2),
            "mc_p95_dd_u": None, "mc_prob_profit_pct": None,
        }

    wins = [b for b in ordered if b.status == "won"]
    win_p = max(0.25, min(0.75, len(wins) / n))
    avg_odd = sum(float(b.book_odd or 1.85) for b in ordered) / n
    rng = random.Random(2026)
    dds = []
    prof_cnt = 0
    win_gain = max(0.2, avg_odd - 1.0)
    for _ in range(sims):
        e = pk = mdd = 0.0
        for _ in range(horizon):
            e += win_gain if rng.random() < win_p else -1.0
            if e > pk:
                pk = e
            if (pk - e) > mdd:
                mdd = pk - e
        dds.append(mdd)
        if e > 0:
            prof_cnt += 1
    dds.sort()
    p95_dd = dds[int(0.95 * (sims - 1))]
    return {
        "cur_dd_u": round(cur_dd, 2),
        "max_dd_u": round(max_dd, 2),
        "mc_p95_dd_u": round(p95_dd, 1),
        "mc_prob_profit_pct": round((prof_cnt / sims) * 100.0, 1),
    }


def _evaluate_circuit_breaker(db: Session) -> Tuple[bool, str]:
    """Auto-pauses Live bets if trailing Live performance crosses safety stop limits."""
    st = _load_sharp_state(db)
    if st.get("cb_manual_override_until", 0) > time.time():
        return False, ""
    live_settled = (
        db.query(BetRecord)
        .filter(BetRecord.is_auto == True, BetRecord.status.in_(["won", "lost"]))
        .order_by(BetRecord.id.desc())
        .all()
    )
    live_settled = [b for b in live_settled if (b.mode or "live") == "live"]
    recent_30 = live_settled[:30]
    if len(recent_30) >= CIRCUIT_BREAKER_MIN_BETS:
        staked = sum(float(b.stake) for b in recent_30)
        profit = sum(float(b.profit) for b in recent_30)
        roi = (profit / staked) * 100.0 if staked > 0 else 0.0
        if roi < CIRCUIT_BREAKER_ROI_FLOOR:
            return True, f"Վերջին {len(recent_30)} Live խաղերի ROI-ն ({roi:.1f}%) ցածր է {CIRCUIT_BREAKER_ROI_FLOOR}% շեմից"
    clvs_20 = [
        ((b.book_odd / b.closing_odd) - 1.0) * 100.0
        for b in live_settled[:25]
        if b.closing_odd and b.closing_odd > 1.01
    ][:20]
    if len(clvs_20) >= 15:
        avg_c = sum(clvs_20) / len(clvs_20)
        if avg_c < CIRCUIT_BREAKER_CLV_FLOOR:
            return True, f"Վերջին {len(clvs_20)} Live խաղերի միջին CLV-ն ({avg_c:.2f}%) ցածր է {CIRCUIT_BREAKER_CLV_FLOOR}%-ից"
    return False, ""


async def _send_telegram(text_msg: str, dedup_key: Optional[str] = None, db: Optional[Session] = None) -> bool:
    """Instant Telegram Push Alert with DB-persisted deduplication."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    if dedup_key and db is not None:
        st = _load_sharp_state(db)
        sent_keys: List[str] = list(st.get("tg_sent_keys") or [])
        if dedup_key in sent_keys:
            return False
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            r = await client.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": text_msg,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
            )
            ok = r.status_code == 200
    except Exception:
        ok = False
    if ok:
        SYNC_META["tg_sent_count"] = int(SYNC_META.get("tg_sent_count") or 0) + 1
        if dedup_key and db is not None:
            st = _load_sharp_state(db)
            sent_keys = list(st.get("tg_sent_keys") or [])
            sent_keys.append(dedup_key)
            _save_sharp_state(db, {"tg_sent_keys": sent_keys[-300:]})
    return ok


def _sharp_interval_for_rem(rem_int: Optional[int]) -> Tuple[int, str, bool]:
    if SHARP_INTERVAL_MIN_RAW:
        return SHARP_COOLDOWN_SEC, f"{SHARP_INTERVAL_MIN}ր", False
    if rem_int is not None and rem_int > SHARP_PRO_THRESHOLD:
        return 120 * 60, "2ժ Pro", False
    if rem_int is not None and rem_int < SHARP_ECO_THRESHOLD:
        return 720 * 60, "Էկո 12ժ", True
    return 360 * 60, "6ժ", False


def _sharp_odd_for_code(sh: Optional[Dict[str, Any]], pick_code: str) -> Optional[float]:
    if not sh:
        return None
    c = (pick_code or "").upper()
    direct = {"1": "nv_1", "X": "nv_x", "2": "nv_2", "1X": "nv_1x", "X2": "nv_x2", "O2.5": "nv_o25", "O25": "nv_o25", "U2.5": "nv_u25", "U25": "nv_u25"}
    if c in direct:
        v = sh.get(direct[c])
        return float(v) if (v and float(v) > 1.01) else None
    sp_l = sh.get("sp_line")
    if sp_l is not None and c.startswith(("SP_H_", "NBA_SP_H_", "AH_H_")):
        ln = _safe_float(c.split("_")[-1])
        if ln is not None and abs(ln - float(sp_l)) < 0.01 and sh.get("nv_sp_h"):
            return float(sh["nv_sp_h"])
    if sp_l is not None and c.startswith(("SP_A_", "NBA_SP_A_", "AH_A_")):
        ln = _safe_float(c.split("_")[-1])
        if ln is not None and abs(ln - (-float(sp_l))) < 0.01 and sh.get("nv_sp_a"):
            return float(sh["nv_sp_a"])
    tl = sh.get("tot_line")
    if tl is not None and c.startswith(("TOT_O_", "NBA_O_")):
        ln = _safe_float(c.split("_")[-1])
        if ln is not None and abs(ln - float(tl)) < 0.01 and sh.get("nv_o_tot"):
            return float(sh["nv_o_tot"])
    if tl is not None and c.startswith(("TOT_U_", "NBA_U_")):
        ln = _safe_float(c.split("_")[-1])
        if ln is not None and abs(ln - float(tl)) < 0.01 and sh.get("nv_u_tot"):
            return float(sh["nv_u_tot"])
    return None


def _build_sharp_targets(sh: Dict[str, Any], fair: Dict[str, Any], s1_lbl: str = "Տանտեր (1)", s2_lbl: str = "Հյուր (2)") -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    mod_probs = {"1": fair.get("p1"), "2": fair.get("p2"), "O2.5": fair.get("p_over"), "U2.5": fair.get("p_under"), "O25": fair.get("p_over"), "U25": fair.get("p_under")}
    if fair.get("double_chance"):
        mod_probs["1X"] = round(1.0 / fair["double_chance"]["1X"], 4)
        mod_probs["X2"] = round(1.0 / fair["double_chance"]["X2"], 4)

    sp_l = sh.get("sp_line")
    tl = sh.get("tot_line")
    sp_h_lbl = f"Ֆորա Տ ({sp_l:+g})" if sp_l is not None else "Ֆորա Տ"
    sp_a_lbl = f"Ֆորա Հ ({-sp_l:+g})" if sp_l is not None else "Ֆորա Հ"
    sp_h_code = f"SP_H_{sp_l:g}" if sp_l is not None else "SP_H"
    sp_a_code = f"SP_A_{-sp_l:g}" if sp_l is not None else "SP_A"
    tot_o_code = f"TOT_O_{tl:g}" if tl is not None else "TOT_O"
    tot_u_code = f"TOT_U_{tl:g}" if tl is not None else "TOT_U"
    st_map = sh.get("steam_map") or {}
    src_short = sh.get("source") or "Sharp"
    raw_items = [
        (s1_lbl, "1", "1", sh.get("nv_1")),
        (s2_lbl, "2", "2", sh.get("nv_2")),
        (sp_h_lbl, sp_h_code, "SP_H", sh.get("nv_sp_h")),
        (sp_a_lbl, sp_a_code, "SP_A", sh.get("nv_sp_a")),
        ("1X (Տ չի պարտ.)", "1X", "1X", sh.get("nv_1x")),
        ("X2 (Հ չի պարտ.)", "X2", "X2", sh.get("nv_x2")),
        ("Over 2.5", "O2.5", "O2.5", sh.get("nv_o25")),
        ("Under 2.5", "U2.5", "U2.5", sh.get("nv_u25")),
    ]
    if tl is not None and (abs(float(tl) - 2.5) >= 0.01 or not sh.get("nv_o25")):
        raw_items.append((f"Over {tl:g}", tot_o_code, "TOT_O", sh.get("nv_o_tot")))
        raw_items.append((f"Under {tl:g}", tot_u_code, "TOT_U", sh.get("nv_u_tot")))
    pts: List[Dict[str, Any]] = []
    wide: List[Dict[str, Any]] = []
    for lbl, ck, st_key, nv in raw_items:
        if not nv or nv <= 1.02:
            continue
        sh_p = 1.0 / nv
        mp = mod_probs.get(ck) or mod_probs.get(st_key)
        model_ok = bool(mp and (mp >= sh_p - 0.01) and abs(mp - sh_p) <= 0.15)
        st_info = st_map.get(st_key) or (st_map.get("O25") if st_key == "O2.5" else (st_map.get("U25") if st_key == "U2.5" else None))
        is_st = bool(st_info)
        score = (100 if is_st else 0) + (25 if model_ok else 0) + (10 if "60/40" in src_short else 0) - abs(nv - 1.78) * 10
        item = {
            "label": lbl, "code": ck, "nv": nv, "source": src_short,
            "t0": round(max(1.50, nv * 0.985), 2),
            "t25": round(max(1.50, nv * 1.015), 2),
            "is_steam": is_st, "model_ok": model_ok, "score": round(score, 2),
            "open": st_info["open"] if st_info else None,
            "now_ref": st_info["now"] if st_info else nv,
            "is_line_steam": bool(st_info and st_info.get("is_line")),
            "drop_pct": st_info["drop_pct"] if st_info else 0.0,
        }
        if MIN_SHARP_ODD <= nv <= MAX_PROMO_ODD:
            pts.append(item)
        if MIN_SHARP_ODD <= nv <= MAX_WIDE_ODD:
            wide.append(item)
    pts.sort(key=lambda x: x["score"], reverse=True)
    wide.sort(key=lambda x: x["score"], reverse=True)
    if pts:
        pts[0]["is_top"] = True
    return pts, wide


def _select_best_auto_picks(m: MatchRecord, fair: Dict[str, Any], sh: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Select up to 3 uncorrelated >= 1.53 virtual bets per match (max 1 SIDE, 1 TOTAL, 1 SPECIAL)."""
    picks: List[Dict[str, Any]] = []
    pts, wide = _build_sharp_targets(sh, fair) if sh else ([], [])

    def _top_sharp_for_slot(slot: str) -> Optional[Dict[str, Any]]:
        for pool in (pts, wide):
            for it in pool:
                if _slot_for_code(it["code"]) == slot and it["nv"] >= MIN_SHARP_ODD:
                    return it
        return None

    # Tennis: strictly 1 H2H Sharp pick >= 1.53 (no model-only fallback)
    if m.sport == "tennis":
        top_s = _top_sharp_for_slot("SIDE")
        if top_s:
            p_lbl = m.home_team if top_s["code"] == "1" else m.away_team
            tag = "SHARP_STEAM" if top_s["is_steam"] else "SHARP"
            picks.append({
                "slot": "SIDE", "pick_code": top_s["code"],
                "market_label": f"{p_lbl} ({top_s['code']}) • {top_s['source']}",
                "fair_odd": top_s["nv"], "source_tag": tag,
            })
        return picks

    v = fair.get("verdict") or {}
    v_code = str(v.get("code") or "")
    v_odd = float(v.get("fair_odd") or 0.0)
    v_slot = _slot_for_code(v_code)

    # 1. SIDE slot (1X2 / Double Chance / Spread / AH)
    side_pick: Optional[Dict[str, Any]] = None
    if v.get("is_golden") and v_slot == "SIDE" and v_odd >= MIN_SHARP_ODD:
        sh_odd = _sharp_odd_for_code(sh, v_code)
        if sh_odd is None or sh_odd >= MIN_SHARP_ODD:
            side_pick = {"slot": "SIDE", "pick_code": v_code, "market_label": v["pick"], "fair_odd": sh_odd or v_odd, "source_tag": "GOLDEN"}
    if not side_pick and sh:
        top_s = _top_sharp_for_slot("SIDE")
        if top_s:
            side_pick = {
                "slot": "SIDE", "pick_code": top_s["code"],
                "market_label": f"{top_s['label']} ({top_s['source']})",
                "fair_odd": top_s["nv"], "source_tag": "SHARP_STEAM" if top_s["is_steam"] else "SHARP",
            }
    if not side_pick and not sh:
        if v_code and v_slot == "SIDE" and v_odd >= MIN_SHARP_ODD:
            side_pick = {"slot": "SIDE", "pick_code": v_code, "market_label": v["pick"], "fair_odd": v_odd, "source_tag": "MODEL"}
        elif m.sport == "football":
            cands = []
            for ck, lb, pb, od in [
                ("1", f"{m.home_team} Հաղթանակ (1)", fair.get("p1", 0), fair.get("odd1", 0)),
                ("2", f"{m.away_team} Հաղթանակ (2)", fair.get("p2", 0), fair.get("odd2", 0)),
                ("1X", f"{m.home_team} (1X)", (fair.get("p1", 0) + fair.get("px", 0)), (fair.get("double_chance") or {}).get("1X", 0)),
                ("X2", f"{m.away_team} (X2)", (fair.get("p2", 0) + fair.get("px", 0)), (fair.get("double_chance") or {}).get("X2", 0)),
            ]:
                if od and MIN_SHARP_ODD <= float(od) <= MAX_PROMO_ODD and float(pb) >= 0.45:
                    cands.append((float(pb), ck, lb, float(od)))
            if cands:
                cands.sort(reverse=True)
                _, ck, lb, od = cands[0]
                side_pick = {"slot": "SIDE", "pick_code": ck, "market_label": lb, "fair_odd": od, "source_tag": "MODEL"}
        elif m.sport == "nba":
            ln = fair.get("ah_line")
            if ln is not None:
                ph, pa = float(fair.get("p_ah_home", 0)), float(fair.get("p_ah_away", 0))
                if ph >= pa and MIN_SHARP_ODD <= float(fair.get("odd_ah_home", 0)) <= MAX_PROMO_ODD:
                    side_pick = {"slot": "SIDE", "pick_code": f"NBA_SP_H_{ln:g}", "market_label": f"{m.home_team} Ֆորա ({ln:+g})", "fair_odd": float(fair["odd_ah_home"]), "source_tag": "MODEL"}
                elif MIN_SHARP_ODD <= float(fair.get("odd_ah_away", 0)) <= MAX_PROMO_ODD:
                    side_pick = {"slot": "SIDE", "pick_code": f"NBA_SP_A_{-ln:g}", "market_label": f"{m.away_team} Ֆորա ({-ln:+g})", "fair_odd": float(fair["odd_ah_away"]), "source_tag": "MODEL"}
    if side_pick:
        picks.append(side_pick)

    # 2. TOTAL slot (Over / Under goals or points)
    tot_pick: Optional[Dict[str, Any]] = None
    if v.get("is_golden") and v_slot == "TOTAL" and v_odd >= MIN_SHARP_ODD:
        sh_odd = _sharp_odd_for_code(sh, v_code)
        if sh_odd is None or sh_odd >= MIN_SHARP_ODD:
            tot_pick = {"slot": "TOTAL", "pick_code": v_code, "market_label": v["pick"], "fair_odd": sh_odd or v_odd, "source_tag": "GOLDEN"}
    if not tot_pick and sh:
        top_t = _top_sharp_for_slot("TOTAL")
        if top_t:
            tot_pick = {
                "slot": "TOTAL", "pick_code": top_t["code"],
                "market_label": f"{top_t['label']} ({top_t['source']})",
                "fair_odd": top_t["nv"], "source_tag": "SHARP_STEAM" if top_t["is_steam"] else "SHARP",
            }
    if not tot_pick and not sh:
        if v_code and v_slot == "TOTAL" and v_odd >= MIN_SHARP_ODD:
            tot_pick = {"slot": "TOTAL", "pick_code": v_code, "market_label": v["pick"], "fair_odd": v_odd, "source_tag": "MODEL"}
        else:
            tl = fair.get("total_line")
            po, pu = float(fair.get("p_over", 0)), float(fair.get("p_under", 0))
            oo, ou = float(fair.get("odd_over", 0)), float(fair.get("odd_under", 0))
            if tl is not None:
                pref_o = po >= pu
                side_k = "O" if pref_o else "U"
                side_nm = "Over" if pref_o else "Under"
                sel_o = oo if pref_o else ou
                if not (MIN_SHARP_ODD <= sel_o <= MAX_PROMO_ODD):
                    pref_o = not pref_o
                    side_k = "O" if pref_o else "U"
                    side_nm = "Over" if pref_o else "Under"
                    sel_o = oo if pref_o else ou
                if MIN_SHARP_ODD <= sel_o <= MAX_PROMO_ODD:
                    if m.sport == "nba":
                        ck = f"NBA_{side_k}_{tl:g}"
                    elif abs(float(tl) - 2.5) < 0.01:
                        ck = f"{side_k}2.5"
                    else:
                        ck = f"TOT_{side_k}_{tl:g}"
                    tot_pick = {"slot": "TOTAL", "pick_code": ck, "market_label": f"Տոտալ {side_nm} {tl:g}", "fair_odd": sel_o, "source_tag": "MODEL"}
    if tot_pick:
        picks.append(tot_pick)

    # 3. SPECIAL slot (Quant v24: Cards v3 with realistic 1.83 bookie line; Corners in Shadow)
    if m.sport == "football" and m.league in FDATA_DOMESTIC_LEAGUES:
        sp_cands = []
        for grp_key, pfx, label_root, min_p in [
            ("cards", "CRD", "Դեղին քարտեր (NB v3)", 0.58),
            ("corners", "COR", "Անկյունայիններ (NB)", 0.59),
        ]:
            g = fair.get(grp_key) or {}
            if not g.get("real"):
                continue
            mn = g.get("main") or {}
            ln = mn.get("line")
            if ln is None:
                continue
            for sk, snm, pb, od in [("O", "Over", mn.get("p_over", 0), mn.get("odd_over", 0)), ("U", "Under", mn.get("p_under", 0), mn.get("odd_under", 0))]:
                if float(pb) >= min_p and MIN_SHARP_ODD <= float(od) <= 2.20:
                    sp_cands.append((float(pb) + (0.04 if pfx == "CRD" else 0.0), float(pb), f"{pfx}_{sk}_{ln:g}", f"{label_root} {snm} {ln:g}", float(od)))
        if sp_cands:
            sp_cands.sort(reverse=True)
            _, raw_pb, ck, lb, od = sp_cands[0]
            # Use realistic two-way market price (1.83) instead of model's own fair_odd (eliminates phantom pricing)
            mkt_book_odd = REALISTIC_CARDS_BOOK_ODD
            real_ev = round(((raw_pb * mkt_book_odd) - 1.0) * 100.0, 2)
            picks.append({
                "slot": "SPECIAL", "pick_code": ck, "market_label": lb,
                "fair_odd": od, "book_odd": mkt_book_odd, "ev_pct": real_ev,
                "source_tag": "GOLDEN", "prob": raw_pb, "has_real_market": True,
            })

    # Quant v24 Gatekeeper: Real Market Pricing Only + True Top-Down Sharp (+2.0% EV) + Spread Freeze + NBA EPM Guard
    nba_inj_p = _nba_injury_profile(m.players or []) if m.sport == "nba" else None
    prev_map = (sh or {}).get("prev_nv_map") or {}
    enriched: List[Dict[str, Any]] = []
    for pk in picks:
        c = pk["pick_code"]
        mode = _mode_for_bet(m.sport, c)
        is_special = pk["slot"] == "SPECIAL"

        # 1. Attach REAL market book_odd (Line Shop best odd or Sharp Pinnacle/BF)
        if not is_special:
            mkt = _market_price_for_pick(sh, c)
            if mkt:
                pk["book_odd"] = mkt["book_odd"]
                pk["has_real_market"] = True
                if mkt["from_line_shop"] and mkt["book_odd"] > float(pk["fair_odd"]):
                    pk["market_label"] = f"{pk['market_label']} • {mkt['book_name']}"
                # Compute honest EV against fair_odd (for MODEL/GOLDEN) or Sharp no-vig (for SHARP)
                ref_fair = mkt["sharp_fair"] if pk["source_tag"] in ("SHARP", "SHARP_STEAM") else float(pk["fair_odd"])
                pk["ev_pct"] = round(((1.0 / max(1.01, ref_fair)) * mkt["book_odd"] - 1.0) * 100.0, 2)
                # True Top-Down Sharp Gate: blind 0% EV Sharp goes to Shadow; Live needs >= +2.0% Line Shop EV or Steam
                if pk["source_tag"] == "SHARP" and mkt["topdown_ev_pct"] < MIN_SHARP_TOPDOWN_EV:
                    mode = "shadow"
            else:
                # NO real market line available yet -> NEVER place in Live with phantom model odd!
                pk["book_odd"] = float(pk["fair_odd"])
                pk["ev_pct"] = 0.0
                pk["has_real_market"] = False
                mode = "shadow"

        # 2. Enforce minimum real odds threshold (>= 1.50)
        if float(pk.get("book_odd") or 0.0) < 1.50:
            mode = "shadow"

        # 3. NBA EPM Injury Guard: move SIDE pick to shadow if backed team misses >=4.0 EPM pts
        if m.sport == "nba" and pk["slot"] == "SIDE" and nba_inj_p:
            backing_home = (c == "1") or c.startswith(("NBA_SP_H_", "SP_H_"))
            backing_away = (c == "2") or c.startswith(("NBA_SP_A_", "SP_A_"))
            if (backing_home and (nba_inj_p["home_impact"] >= 4.0 or nba_inj_p["home_q_impact"] >= 4.5)) or (
                backing_away and (nba_inj_p["away_impact"] >= 4.0 or nba_inj_p["away_q_impact"] >= 4.5)
            ):
                mode = "shadow"

        # 4. Staleness Check on Sharp picks: if odds already dropped >2.5% from previous snapshot, demote to shadow
        if pk["source_tag"] in ("SHARP", "SHARP_STEAM") and c in prev_map:
            prev_o = float(prev_map[c] or 0.0)
            cur_o = float(pk["fair_odd"] or 0.0)
            if prev_o > 1.05 and cur_o > 1.01 and ((prev_o - cur_o) / prev_o) > STALE_DROP_PCT:
                mode = "shadow"

        pk["mode"] = mode
        est_p = float(pk.get("prob") or (1.0 / max(1.01, float(pk["fair_odd"]))))
        pk["kelly_pct"] = _calc_quarter_kelly_pct(est_p, float(pk["book_odd"]))
        enriched.append(pk)
    return enriched


def _sim_profit_at_mult(b: BetRecord, mult: float) -> float:
    if b.status == "void":
        return 0.0
    if b.status == "lost":
        return float(b.profit)
    if b.status == "won":
        adj_odd = max(1.01, float(b.book_odd or b.fair_odd) * mult)
        full_orig = float(b.stake) * max(0.01, float(b.book_odd) - 1.0)
        frac = min(1.0, max(0.0, float(b.profit) / full_orig)) if full_orig > 0 else 1.0
        return round(float(b.stake) * (adj_odd - 1.0) * frac, 2)
    return 0.0


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def invalidate_cache():
    CACHE["matches_payload"] = None
    CACHE["matches_ts"] = 0.0


def format_yerevan_time(iso_str: str) -> str:
    if not iso_str:
        return "TBD"
    try:
        clean = iso_str.strip().replace(" ", "T")
        if clean.endswith("Z"):
            clean = clean[:-1] + "+00:00"
        elif "+" not in clean[10:] and "-" not in clean[10:]:
            clean += "+00:00"
        dt = datetime.fromisoformat(clean).astimezone(YEREVAN_TZ)
        return dt.strftime("%d.%m • %H:%M YVN")
    except Exception:
        return iso_str[:16]


def norm_team(name: str) -> str:
    raw = (name or "").lower().translate(str.maketrans({"ı": "i", "ł": "l", "ø": "o", "đ": "d", "ß": "ss"}))
    raw = unicodedata.normalize("NFKD", raw).encode("ascii", "ignore").decode("ascii")
    s = re.sub(r"[^a-z0-9\s]", " ", raw)
    s = re.sub(r"\b(fc|cf|sc|ac|as|ss|ud|cd|rcd|rc|ca|sv|vfb|vfl|tsg|fsv|rb|afc|ogc|osc|aj|fk|sk|jk|kv|vv|krc|kvc|kaa|rsc|fcv|rkc)\b", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return TEAM_ALIASES.get(s, s)


def _norm_player(name: str) -> str:
    raw = (name or "").lower().translate(str.maketrans({"ı": "i", "ł": "l", "ø": "o", "đ": "d", "ß": "ss"}))
    raw = unicodedata.normalize("NFKD", raw).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"\s+", " ", re.sub(r"[^a-z\s]", " ", raw)).strip()


def _player_match(a: str, b: str) -> bool:
    na, nb = _norm_player(a), _norm_player(b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    ta, tb = na.split(), nb.split()
    return ta[-1] == tb[-1] and len(ta[-1]) >= 3 and ta[0][0] == tb[0][0]


def _safe_float(val: Any) -> Optional[float]:
    try:
        if val is None or str(val).strip() == "":
            return None
        return float(val)
    except Exception:
        return None


def _current_season_codes(today: date) -> Tuple[int, str, str]:
    start_yr = today.year if today.month >= 7 else today.year - 1
    curr = f"{start_yr % 100:02d}{(start_yr + 1) % 100:02d}"
    prev = f"{(start_yr - 1) % 100:02d}{start_yr % 100:02d}"
    return start_yr, curr, prev


# =============================================================================
# 2. APEX QUANT ENGINE (OPPONENT-ADJUSTED DIXON-COLES + ELO ENSEMBLE + NBA)
# =============================================================================
def _poisson_pmf(k: int, lam: float) -> float:
    return (1.0 if k == 0 else 0.0) if lam <= 0 else (math.exp(-lam) * (lam ** k)) / math.factorial(k)


def _poisson_over(lam: float, line: float) -> float:
    under = sum(_poisson_pmf(k, lam) for k in range(int(math.floor(line)) + 1))
    return max(0.01, min(0.99, 1.0 - under))


def _nbinom_pmf(k: int, mu: float, r: float = 6.0) -> float:
    """Exact Negative Binomial PMF parameterized by mean mu and dispersion r (pure math, zero extra deps)."""
    if mu <= 0.0:
        return 1.0 if k == 0 else 0.0
    p = r / (r + mu)
    log_coeff = math.lgamma(k + r) - math.lgamma(k + 1) - math.lgamma(r)
    log_prob = log_coeff + r * math.log(p) + k * math.log(max(1e-12, 1.0 - p))
    return math.exp(log_prob)


def _nbinom_over(mu: float, line: float, r: float = 6.0) -> float:
    """P(X > line) under Negative Binomial (handles overdispersion/clustering in yellow cards & corners)."""
    under = sum(_nbinom_pmf(k, mu, r) for k in range(int(math.floor(line)) + 1))
    return max(0.01, min(0.99, 1.0 - under))


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _to_fair_odd(prob: float) -> float:
    return round(1.0 / max(0.005, min(0.995, prob)), 2)


def _elo_1x2(elo_h: float, elo_a: float, home_elo_bonus: float = 55.0, base_draw: float = 0.27) -> Tuple[float, float, float]:
    diff = (elo_h + home_elo_bonus) - elo_a
    exp_h = 1.0 / (1.0 + 10.0 ** (-diff / 400.0))
    # Draw probability peaks when teams are evenly matched and decays smoothly with Elo gap
    p_draw = max(0.11, min(0.34, base_draw * math.exp(-((diff / 340.0) ** 2))))
    rem = 1.0 - p_draw
    # Solve for p1, p2 such that p1 + 0.5*p_draw = exp_h
    p1 = max(0.03, min(rem - 0.03, exp_h - 0.5 * p_draw))
    p2 = max(0.03, rem - p1)
    tot = p1 + p_draw + p2
    return p1 / tot, p_draw / tot, p2 / tot


def _build_matrix(lam_h: float, lam_a: float, rho: float, max_g: int = 8) -> List[List[float]]:
    mat = [[0.0] * (max_g + 1) for _ in range(max_g + 1)]
    tot = 0.0
    for i in range(max_g + 1):
        for j in range(max_g + 1):
            tau = 1.0
            if i == 0 and j == 0:
                tau = max(0.01, 1.0 - lam_h * lam_a * rho)
            elif i == 0 and j == 1:
                tau = max(0.01, 1.0 + lam_h * rho)
            elif i == 1 and j == 0:
                tau = max(0.01, 1.0 + lam_a * rho)
            elif i == 1 and j == 1:
                tau = max(0.01, 1.0 - rho)
            p = tau * _poisson_pmf(i, lam_h) * _poisson_pmf(j, lam_a)
            mat[i][j] = p
            tot += p
    for i in range(max_g + 1):
        for j in range(max_g + 1):
            mat[i][j] /= tot
    return mat


def _ah_single(mat: List[List[float]], line: float) -> float:
    win = push = 0.0
    n = len(mat)
    for i in range(n):
        for j in range(n):
            v = i + line - j
            if v > 0.001:
                win += mat[i][j]
            elif abs(v) <= 0.001:
                push += mat[i][j]
    return win / max(0.01, 1.0 - push)


def _ah_prob(mat: List[List[float]], line: float) -> float:
    if abs((abs(line * 4) % 2) - 1.0) < 0.01:
        return 0.5 * (_ah_single(mat, line - 0.25) + _ah_single(mat, line + 0.25))
    return _ah_single(mat, line)


def _tot_single(mat: List[List[float]], line: float) -> float:
    over = push = 0.0
    n = len(mat)
    for i in range(n):
        for j in range(n):
            t = i + j
            if t > line + 0.001:
                over += mat[i][j]
            elif abs(t - line) <= 0.001:
                push += mat[i][j]
    return over / max(0.01, 1.0 - push)


def _tot_prob(mat: List[List[float]], line: float) -> float:
    if abs((abs(line * 4) % 2) - 1.0) < 0.01:
        return 0.5 * (_tot_single(mat, line - 0.25) + _tot_single(mat, line + 0.25))
    return _tot_single(mat, line)


def calc_football(m: MatchRecord, w: Dict[str, float]) -> Dict[str, Any]:
    em = m.extra_metrics or {}
    avg = max(0.8, m.league_avg_goals)
    lg_home_adv = float(em.get("league_home_adv", w["football_home_adv"]))
    ctx_h = (1 + m.home_lineup * w["lineup_impact_scale"]) * (1 + m.home_rest * w["fatigue_impact"]) * (1 + m.motivation * 0.02)
    ctx_a = (1 + m.away_lineup * w["lineup_impact_scale"]) * (1 + m.away_rest * w["fatigue_impact"]) * (1 + m.motivation * 0.015)

    # Apply mild conservative shrinkage toward league mean to prevent overconfident tails
    h_att = 0.90 * m.home_npxg + 0.10 * avg
    h_dfn = 0.90 * m.home_xga + 0.10 * avg
    a_att = 0.90 * m.away_npxg + 0.10 * avg
    a_dfn = 0.90 * m.away_xga + 0.10 * avg

    lam_h = max(0.22, min(4.2, avg * (h_att / avg) * (a_dfn / avg) * lg_home_adv * ctx_h))
    lam_a = max(0.20, min(3.8, avg * (a_att / avg) * (h_dfn / avg) * ctx_a))
    mat = _build_matrix(lam_h, lam_a, w["dixon_coles_rho"], 8)

    dc_p1 = sum(mat[i][j] for i in range(9) for j in range(9) if i > j)
    dc_px = sum(mat[i][j] for i in range(9) for j in range(9) if i == j)
    dc_p2 = sum(mat[i][j] for i in range(9) for j in range(9) if i < j)

    # Hybrid Dixon-Coles (62%) + Club Elo (38%) ensemble when real Elo is available
    elo_h = _safe_float(em.get("elo_h"))
    elo_a = _safe_float(em.get("elo_a"))
    if elo_h is not None and elo_a is not None:
        e1, ex, e2 = _elo_1x2(elo_h, elo_a, home_elo_bonus=55.0)
        p1 = 0.62 * dc_p1 + 0.38 * e1
        px = 0.62 * dc_px + 0.38 * ex
        p2 = 0.62 * dc_p2 + 0.38 * e2
    else:
        p1, px, p2 = dc_p1, dc_px, dc_p2
    s_tot = p1 + px + p2
    p1, px, p2 = p1 / s_tot, px / s_tot, p2 / s_tot

    # Quant v22: Temperature Scaling + Bayesian Market Blending with Sharp Pinnacle/Betfair when available
    _sh_pre = em.get("sharp") or {}
    if _sh_pre.get("nv_1") and _sh_pre.get("nv_x") and _sh_pre.get("nv_2"):
        _sp1, _spx, _sp2 = 1.0 / float(_sh_pre["nv_1"]), 1.0 / float(_sh_pre["nv_x"]), 1.0 / float(_sh_pre["nv_2"])
        p1 = _calibrate_and_blend(p1, _sp1, alpha=0.25, temperature=TEMP_SCALE_FOOTBALL)
        px = _calibrate_and_blend(px, _spx, alpha=0.25, temperature=TEMP_SCALE_FOOTBALL)
        p2 = _calibrate_and_blend(p2, _sp2, alpha=0.25, temperature=TEMP_SCALE_FOOTBALL)
        _bs = p1 + px + p2
        p1, px, p2 = p1 / _bs, px / _bs, p2 / _bs

    p_btts = sum(mat[i][j] for i in range(1, 9) for j in range(1, 9))
    p_ho15 = sum(mat[i][j] for i in range(2, 9) for j in range(9))
    p_ao15 = sum(mat[i][j] for i in range(9) for j in range(2, 9))

    ah_ladder = []
    for h in [-1.5, -1.25, -1.0, -0.75, -0.5, -0.25, 0.0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5]:
        ph = _ah_prob(mat, h)
        ah_ladder.append({"line": h, "p_home": round(ph, 4), "p_away": round(1 - ph, 4), "odd_home": _to_fair_odd(ph), "odd_away": _to_fair_odd(1 - ph)})
    main_ah = min(ah_ladder, key=lambda x: abs(x["p_home"] - 0.5))

    totals_ladder = []
    for t in [1.5, 2.0, 2.25, 2.5, 2.75, 3.0, 3.5]:
        po = _tot_prob(mat, t)
        totals_ladder.append({"line": t, "p_over": round(po, 4), "p_under": round(1 - po, 4), "odd_over": _to_fair_odd(po), "odd_under": _to_fair_odd(1 - po)})
    main_tot = min(totals_ladder, key=lambda x: abs(x["p_over"] - 0.5))

    fh_s = w.get("first_half_goal_share", 0.44)
    m1h = _build_matrix(lam_h * fh_s, lam_a * fh_s, w["dixon_coles_rho"] * 0.6, 5)
    p1_1h = sum(m1h[i][j] for i in range(6) for j in range(6) if i > j)
    px_1h = sum(m1h[i][j] for i in range(6) for j in range(6) if i == j)
    p2_1h = sum(m1h[i][j] for i in range(6) for j in range(6) if i < j)
    po05_1h = sum(m1h[i][j] for i in range(6) for j in range(6) if i + j > 0.5)
    po15_1h = sum(m1h[i][j] for i in range(6) for j in range(6) if i + j > 1.5)
    p_dnb_h = _ah_single(mat, 0.0)
    p_o25 = _tot_single(mat, 2.5)
    p_u25 = 1.0 - p_o25

    c_h = float(em.get("exp_corners_h", 5.2))
    c_a = float(em.get("exp_corners_a", 4.4))
    c_tot = round(c_h + c_a, 1)
    y_h_raw = float(em.get("exp_cards_h", 2.0))
    y_a_raw = float(em.get("exp_cards_a", 2.3))
    is_derby = bool(em.get("is_derby")) or _is_derby_match(m.home_team, m.away_team)
    ref_idx = float(em.get("ref_index") or 1.0)
    crd_mult, crd_tags = _cards_context_multiplier(lam_h, lam_a, is_derby=is_derby, ref_index=ref_idx)
    y_h = round(y_h_raw * crd_mult, 2)
    y_a = round(y_a_raw * crd_mult, 2)
    y_tot = round(y_h + y_a, 1)

    corners_ladder = []
    for ln in [7.5, 8.5, 9.5, 10.5, 11.5]:
        po = _nbinom_over(c_tot, ln, r=NB_CORNERS_DISPERSION_R)
        corners_ladder.append({"line": ln, "p_over": round(po, 4), "p_under": round(1 - po, 4), "odd_over": _to_fair_odd(po), "odd_under": _to_fair_odd(1 - po)})
    main_cor = min(corners_ladder, key=lambda x: abs(x["p_over"] - 0.5))

    cards_ladder = []
    for ln in [2.5, 3.5, 4.5, 5.5]:
        po = _nbinom_over(y_tot, ln, r=NB_CARDS_DISPERSION_R)
        cards_ladder.append({"line": ln, "p_over": round(po, 4), "p_under": round(1 - po, 4), "odd_over": _to_fair_odd(po), "odd_under": _to_fair_odd(1 - po)})
    main_crd = min(cards_ladder, key=lambda x: abs(x["p_over"] - 0.5))

    elo_note = f" (Elo {int(elo_h)} vs {int(elo_a)})" if (elo_h and elo_a) else ""
    edge_cfg = (SYNC_META.get("league_edge_map") or {}).get(m.league) or {"allow_1x2": True, "boost_1x2": False, "ou_priority": True}
    allow_1x2 = edge_cfg.get("allow_1x2", True)
    boost_1x2 = edge_cfg.get("boost_1x2", False)
    ou_priority = edge_cfg.get("ou_priority", True)

    ah_fav_home = main_ah["p_home"] >= main_ah["p_away"]
    ah_pick_lbl = f"{m.home_team} Ֆորա ({main_ah['line']:+g})" if ah_fav_home else f"{m.away_team} Ֆորա ({-main_ah['line']:+g})"
    ah_pick_p = main_ah["p_home"] if ah_fav_home else main_ah["p_away"]
    ah_pick_odd = main_ah["odd_home"] if ah_fav_home else main_ah["odd_away"]

    mt_over = main_tot["p_over"] >= main_tot["p_under"]
    mt_side = "Over" if mt_over else "Under"
    mt_p = main_tot["p_over"] if mt_over else main_tot["p_under"]
    mt_odd = main_tot["odd_over"] if mt_over else main_tot["odd_under"]

    candidates = [
        {"grp": "1X2", "code": "1", "market": f"{m.home_team} Հաղթանակ (1)", "prob": p1, "odd": _to_fair_odd(p1), "bonus": 0.03 if boost_1x2 else 0.0, "reason": f"Տանտերերի գոլային առավելությունը ({lam_h:.2f} vs {lam_a:.2f}{elo_note}) ձևավորում է կայուն գերազանցություն։"},
        {"grp": "1X2", "code": "2", "market": f"{m.away_team} Հաղթանակ (2)", "prob": p2, "odd": _to_fair_odd(p2), "bonus": 0.03 if boost_1x2 else 0.0, "reason": f"Հյուրերը գերազանցում են սպասվող գոլերով ({lam_a:.2f} vs {lam_h:.2f}{elo_note})։"},
        {"grp": "1X2", "code": "1X", "market": f"{m.home_team} Չի պարտվի (1X)", "prob": p1 + px, "odd": _to_fair_odd(p1 + px), "bonus": 0.02 if boost_1x2 else 0.0, "reason": f"Տանտերերի պաշտպանական կայունությունը{elo_note} նվազագույնի է հասցնում պարտության ռիսկը։"},
        {"grp": "1X2", "code": "X2", "market": f"{m.away_team} Չի պարտվի (X2)", "prob": p2 + px, "odd": _to_fair_odd(p2 + px), "bonus": 0.02 if boost_1x2 else 0.0, "reason": f"Հյուրերի կայուն գոլային պոտենցիալը{elo_note} ապահովում է կրկնակի ելքի բարձր հավանականություն։"},
        {"grp": "AH", "code": (f"AH_H_{main_ah['line']}" if ah_fav_home else f"AH_A_{-main_ah['line']}"), "market": ah_pick_lbl, "prob": ah_pick_p, "odd": ah_pick_odd, "bonus": 0.03 if boost_1x2 else 0.01, "reason": f"Ակնհայտ ֆավորիտի խաղում ասիական ֆորան ({lam_h:.2f} vs {lam_a:.2f}{elo_note}) ապահովում է >= 1.50 օպտիմալ գործակից։"},
        {"grp": "OU", "code": "O2.5", "market": "Ընդհանուր Տոտալ Over 2.5", "prob": p_o25, "odd": _to_fair_odd(p_o25), "bonus": 0.05 if ou_priority else 0.02, "reason": f"Սպասվող գոլերի գումարը ({lam_h + lam_a:.2f}) բարձր է՝ Backtest-ով հաստատված Տոտալ շուկայում։"},
        {"grp": "OU", "code": "U2.5", "market": "Ընդհանուր Տոտալ Under 2.5", "prob": p_u25, "odd": _to_fair_odd(p_u25), "bonus": 0.05 if ou_priority else 0.02, "reason": f"Փակ ու կարգապահ խաղի պրոֆիլ ({lam_h + lam_a:.2f} սպասվող գոլ)՝ Backtest-ով պլյուսային Տոտալ շուկայում։"},
        {"grp": "OU", "code": f"TOT_{mt_side[0]}_{main_tot['line']}", "market": f"Ընդհանուր Տոտալ {mt_side} {main_tot['line']}", "prob": mt_p, "odd": mt_odd, "bonus": 0.04 if ou_priority else 0.01, "reason": f"Սպասվող գոլերի գումարով ({lam_h + lam_a:.2f}) հիմնական տոտալ գիծը ({mt_side} {main_tot['line']}) ամենաօպտիմալ >= 1.50 տարբերակն է։"},
    ]
    if em.get("cards_real"):
        crd_side = "Over" if main_crd["p_over"] >= main_crd["p_under"] else "Under"
        crd_p = main_crd["p_over"] if crd_side == "Over" else main_crd["p_under"]
        crd_odd = main_crd["odd_over"] if crd_side == "Over" else main_crd["odd_under"]
        if crd_p >= 0.55:
            candidates.append({
                "grp": "CARDS",
                "code": f"CRD_{crd_side[0]}_{main_crd['line']}",
                "market": f"Դեղին քարտեր {crd_side} {main_crd['line']}",
                "prob": crd_p, "odd": crd_odd, "bonus": 0.06,
                "reason": f"Թիմերի կարգապահական պրոֆիլը տալիս է {y_tot} սպասվող քարտ ({y_h}/{y_a})՝ Backtest-ում ամենաբարձր (58.8%) ճշգրտությամբ շուկայում։",
            })
    if em.get("corners_real"):
        cor_side = "Over" if main_cor["p_over"] >= main_cor["p_under"] else "Under"
        cor_p = main_cor["p_over"] if cor_side == "Over" else main_cor["p_under"]
        cor_odd = main_cor["odd_over"] if cor_side == "Over" else main_cor["odd_under"]
        if cor_p >= 0.55:
            candidates.append({
                "grp": "CORNERS",
                "code": f"COR_{cor_side[0]}_{main_cor['line']}",
                "market": f"Անկյունայիններ {cor_side} {main_cor['line']}",
                "prob": cor_p, "odd": cor_odd, "bonus": 0.03,
                "reason": f"Սպասվող անկյունայինները ({c_tot}՝ {c_h}/{c_a}) ձևավորում են կայուն առավելություն Backtest-ով պլյուսային շուկայում։",
            })

    # Sharp Sanity Guard (Pinnacle / Betfair cross-check): veto absurd picks contradicting sharp market
    sharp = em.get("sharp") or {}
    sh_p1 = (1.0 / sharp["nv_1"]) if sharp.get("nv_1") and sharp["nv_1"] > 1.01 else None
    sh_px = (1.0 / sharp["nv_x"]) if sharp.get("nv_x") and sharp["nv_x"] > 1.01 else None
    sh_p2 = (1.0 / sharp["nv_2"]) if sharp.get("nv_2") and sharp["nv_2"] > 1.01 else None
    sh_o25 = (1.0 / sharp["nv_o25"]) if sharp.get("nv_o25") and sharp["nv_o25"] > 1.01 else None
    sh_u25 = (1.0 / sharp["nv_u25"]) if sharp.get("nv_u25") and sharp["nv_u25"] > 1.01 else None

    def _sharp_prob_for(code: str) -> Optional[float]:
        if code == "1":
            return sh_p1
        if code == "2":
            return sh_p2
        if code == "1X" and sh_p1 is not None and sh_px is not None:
            return min(0.99, sh_p1 + sh_px)
        if code == "X2" and sh_p2 is not None and sh_px is not None:
            return min(0.99, sh_p2 + sh_px)
        if code == "O2.5":
            return sh_o25
        if code == "U2.5":
            return sh_u25
        return None

    def _passes_sharp_guard(c: Dict[str, Any]) -> bool:
        sp = _sharp_prob_for(c["code"])
        if sp is None:
            return True
        if sp < 0.40:
            return False  # Never recommend a side Pinnacle/Betfair prices below 40%
        if (c["prob"] - sp) > 0.18:
            return False  # Never contradict sharp market by >18% (likely injury/lineup trap)
        return True

    raw_pool = candidates if allow_1x2 else ([c for c in candidates if c["grp"] != "1X2"] or candidates)
    safe_pool = [c for c in raw_pool if _passes_sharp_guard(c)]
    sharp_guarded = len(safe_pool) < len(raw_pool)
    pool = safe_pool or raw_pool

    balanced = [c for c in pool if MIN_SHARP_ODD <= c["odd"] <= 2.25 and c["prob"] >= 0.45]
    if not balanced:
        balanced = [c for c in pool if c["odd"] >= MIN_SHARP_ODD and c["prob"] >= 0.45]
    best = max(balanced or pool, key=lambda c: c["prob"] + c["bonus"])
    # Golden Filter (v21): Dynamic from live Backtest (Cards/Corners + positive-ROI league O/U or 1X2, >= 1.53)
    is_golden = False
    edge_map_all = SYNC_META.get("league_edge_map") or {}
    lg_edge = edge_map_all.get(m.league)
    if MIN_SHARP_ODD <= best["odd"] <= 2.15 and best["prob"] >= 0.58:
        if best["grp"] == "CARDS" and em.get("cards_real"):
            is_golden = True
        elif best["grp"] == "CORNERS" and em.get("corners_real"):
            is_golden = True
        elif best["grp"] == "1X2" and lg_edge and lg_edge.get("boost_1x2"):
            is_golden = True
        elif best["grp"] == "OU" and lg_edge and lg_edge.get("ou_priority"):
            is_golden = True

    filter_note = f" ({m.league}-ում 1X2-ը զտված է՝ ըստ Backtest-ի)" if (not allow_1x2 and best["grp"] != "1X2") else ""
    if sharp_guarded:
        filter_note += " • 🛡️ Ստուգված է Pinnacle/Betfair գծով"
    conf_tier = em.get("confidence_tier", "Միջին")
    verdict = {
        "code": best["code"], "pick": best["market"],
        "prob_pct": round(best["prob"] * 100, 1), "fair_odd": best["odd"],
        "confidence": conf_tier, "is_golden": is_golden,
        "reason": best["reason"] + filter_note,
        "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {best['odd']} գործակից (լավագույն գոտի՝ +3%…+14% EV)։",
    }

    ev_markets = [
        {"code": best["code"], "label": f"★ {best['market']}", "fair_odd": best["odd"], "prob": round(best["prob"], 4)},
        {"code": "1", "label": "1 (Տանտեր)", "fair_odd": _to_fair_odd(p1), "prob": round(p1, 4)},
        {"code": "X", "label": "X (Ոչ-ոքի)", "fair_odd": _to_fair_odd(px), "prob": round(px, 4)},
        {"code": "2", "label": "2 (Հյուր)", "fair_odd": _to_fair_odd(p2), "prob": round(p2, 4)},
        {"code": "O2.5", "label": "Տոտալ Over 2.5", "fair_odd": _to_fair_odd(p_o25), "prob": round(p_o25, 4)},
        {"code": "U2.5", "label": "Տոտալ Under 2.5", "fair_odd": _to_fair_odd(p_u25), "prob": round(p_u25, 4)},
        {"code": f"COR_O_{main_cor['line']}", "label": f"Անկյուն. Over {main_cor['line']}", "fair_odd": main_cor["odd_over"], "prob": main_cor["p_over"]},
        {"code": f"COR_U_{main_cor['line']}", "label": f"Անկյուն. Under {main_cor['line']}", "fair_odd": main_cor["odd_under"], "prob": main_cor["p_under"]},
        {"code": f"CRD_O_{main_crd['line']}", "label": f"Քարտեր Over {main_crd['line']}", "fair_odd": main_crd["odd_over"], "prob": main_crd["p_over"]},
        {"code": f"CRD_U_{main_crd['line']}", "label": f"Քարտեր Under {main_crd['line']}", "fair_odd": main_crd["odd_under"], "prob": main_crd["p_under"]},
    ]

    return {
        "lam_h": round(lam_h, 2), "lam_a": round(lam_a, 2), "exp_total": round(lam_h + lam_a, 2),
        "elo_h": int(elo_h) if elo_h else None, "elo_a": int(elo_a) if elo_a else None,
        "p1": round(p1, 4), "px": round(px, 4), "p2": round(p2, 4),
        "odd1": _to_fair_odd(p1), "oddx": _to_fair_odd(px), "odd2": _to_fair_odd(p2),
        "double_chance": {"1X": _to_fair_odd(p1 + px), "12": _to_fair_odd(p1 + p2), "X2": _to_fair_odd(px + p2)},
        "dnb": {"home": _to_fair_odd(p_dnb_h), "away": _to_fair_odd(1 - p_dnb_h)},
        "total_line": main_tot["line"], "p_over": main_tot["p_over"], "p_under": main_tot["p_under"],
        "odd_over": main_tot["odd_over"], "odd_under": main_tot["odd_under"], "totals_ladder": totals_ladder,
        "ah_line": main_ah["line"], "p_ah_home": main_ah["p_home"], "p_ah_away": main_ah["p_away"],
        "odd_ah_home": main_ah["odd_home"], "odd_ah_away": main_ah["odd_away"], "ah_ladder": ah_ladder,
        "team_totals": {"home_o15": _to_fair_odd(p_ho15), "away_o15": _to_fair_odd(p_ao15)},
        "btts": {"yes": _to_fair_odd(p_btts), "no": _to_fair_odd(1 - p_btts)},
        "first_half": {"odd1": _to_fair_odd(p1_1h), "oddx": _to_fair_odd(px_1h), "odd2": _to_fair_odd(p2_1h), "o05": _to_fair_odd(po05_1h), "o15": _to_fair_odd(po15_1h)},
        "corners": {"exp_h": round(c_h, 1), "exp_a": round(c_a, 1), "exp_total": c_tot, "main": main_cor, "ladder": corners_ladder, "real": bool(em.get("corners_real"))},
        "cards": {
            "exp_h": round(y_h, 1), "exp_a": round(y_a, 1), "exp_total": y_tot,
            "main": main_crd, "ladder": cards_ladder, "real": bool(em.get("cards_real")),
            "mult": round(crd_mult, 2), "tags": crd_tags,
            "ref_name": em.get("ref_name"), "ref_index": round(ref_idx, 2), "is_derby": is_derby,
        },
        "verdict": verdict, "ev_markets": ev_markets,
    }


def calc_nba(m: MatchRecord, w: Dict[str, float]) -> Dict[str, Any]:
    pace = (m.home_pace + m.away_pace) / 2.0
    rh = m.home_rest * w["nba_b2b_penalty"] if m.home_rest < 0 else m.home_rest * 0.8
    ra = m.away_rest * w["nba_b2b_penalty"] if m.away_rest < 0 else m.away_rest * 0.8
    mu_h = (m.home_ortg + (m.away_drtg - 114.0) + w["nba_home_pts"] + m.home_lineup + rh) * (pace / 100.0)
    mu_a = (m.away_ortg + (m.home_drtg - 114.0) + m.away_lineup + ra) * (pace / 100.0)
    diff, tot = mu_h - mu_a, mu_h + mu_a
    raw_p1 = _norm_cdf(diff / w["nba_margin_sigma"])
    nba_sharp_pre = (m.extra_metrics or {}).get("sharp") or {}
    sh_nba_p1 = (1.0 / float(nba_sharp_pre["nv_1"])) if (nba_sharp_pre.get("nv_1") and float(nba_sharp_pre["nv_1"]) > 1.01) else None
    p1 = _calibrate_and_blend(raw_p1, sh_nba_p1, alpha=0.45, temperature=TEMP_SCALE_NBA)
    p2 = 1.0 - p1
    inj_prof = _nba_injury_profile(m.players or [])
    main_sp = round(-diff * 2.0) / 2.0
    main_tot = round(tot * 2.0) / 2.0

    ah_ladder = []
    for d in [-4.5, -3.0, -1.5, 0.0, 1.5, 3.0, 4.5]:
        ln = round((main_sp + d) * 2.0) / 2.0
        ph = _norm_cdf((diff + ln) / w["nba_margin_sigma"])
        ah_ladder.append({"line": ln, "p_home": round(ph, 4), "p_away": round(1 - ph, 4), "odd_home": _to_fair_odd(ph), "odd_away": _to_fair_odd(1 - ph)})
    totals_ladder = []
    for d in [-6.0, -3.0, 0.0, 3.0, 6.0]:
        ln = round((main_tot + d) * 2.0) / 2.0
        po = 1.0 - _norm_cdf((ln - tot) / w["nba_total_sigma"])
        totals_ladder.append({"line": ln, "p_over": round(po, 4), "p_under": round(1 - po, 4), "odd_over": _to_fair_odd(po), "odd_under": _to_fair_odd(1 - po)})

    mah = next(x for x in ah_ladder if x["line"] == main_sp)
    mtot = next(x for x in totals_ladder if x["line"] == main_tot)

    nba_sharp = (m.extra_metrics or {}).get("sharp") or {}
    nba_sh_p1 = (1.0 / nba_sharp["nv_1"]) if nba_sharp.get("nv_1") and nba_sharp["nv_1"] > 1.01 else None
    nba_sh_p2 = (1.0 / nba_sharp["nv_2"]) if nba_sharp.get("nv_2") and nba_sharp["nv_2"] > 1.01 else None
    nba_ml_ok = True
    if abs(diff) >= 5.5:
        fav_sh = nba_sh_p1 if diff > 0 else nba_sh_p2
        fav_mp = p1 if diff > 0 else p2
        if fav_sh is not None and (fav_sh < 0.42 or (fav_mp - fav_sh) > 0.18):
            nba_ml_ok = False

    fav_imp = inj_prof["home_impact"] if diff > 0 else inj_prof["away_impact"]
    fav_q_imp = inj_prof["home_q_impact"] if diff > 0 else inj_prof["away_q_impact"]
    if fav_imp >= 4.0 or fav_q_imp >= 4.5:
        nba_ml_ok = False  # Quant v23 NBA EPM Injury Guard: block ML/Spread when major star impact is missing/questionable
    if abs(diff) >= 5.5 and nba_ml_ok:
        fav = m.home_team if diff > 0 else m.away_team
        fav_p = p1 if diff > 0 else p2
        fav_odd = _to_fair_odd(fav_p)
        fav_code = "1" if diff > 0 else "2"
        safe_sp = round((-diff + (3.0 if diff > 0 else -3.0)) * 2) / 2
        p_safe = _norm_cdf((diff + safe_sp) / w["nba_margin_sigma"]) if diff > 0 else (1.0 - _norm_cdf((diff + safe_sp) / w["nba_margin_sigma"]))
        odd_safe = _to_fair_odd(p_safe)
        if fav_odd >= 1.50:
            v_code, v_pick, v_prob, v_odd = fav_code, f"{fav} Հաղթանակ (Moneyline)", fav_p, fav_odd
            v_reason = f"Մոդելը գնահատում է {abs(diff):.1f} միավորի մաքուր առավելություն (ORtg/DRtg և հանգստի հաշվառմամբ)։ Ավելի ապահով ֆորա՝ {safe_sp:+.1f} ({round(p_safe*100,1)}%)։"
        elif odd_safe >= 1.50:
            sp_line = safe_sp if diff > 0 else -safe_sp
            v_code = f"NBA_SP_{'H' if diff > 0 else 'A'}_{sp_line}"
            v_pick, v_prob, v_odd = f"{fav} Ֆորա ({sp_line:+.1f})", p_safe, odd_safe
            v_reason = f"Մաքուր հաղթանակը ցածր է 1.50 շեմից ({fav_odd}), ուստի ընտրվել է օպտիմալ ֆորա՝ {sp_line:+.1f} (սպասվող տարբերություն՝ {abs(diff):.1f} մվ)։"
        else:
            sp_line = main_sp if diff > 0 else -main_sp
            p_m = mah["p_home"] if diff > 0 else mah["p_away"]
            v_code = f"NBA_SP_{'H' if diff > 0 else 'A'}_{sp_line}"
            v_pick, v_prob, v_odd = f"{fav} Հիմնական Ֆորա ({sp_line:+.1f})", p_m, _to_fair_odd(p_m)
            v_reason = f"Թիմերի ուժային տարբերությունը ({abs(diff):.1f} մվ) հիմնական ֆորայով ապահովում է >= 1.50 գործակից։"
        verdict = {
            "code": v_code, "pick": v_pick,
            "prob_pct": round(v_prob * 100, 1), "fair_odd": v_odd,
            "confidence": "Բարձր", "is_golden": False, "reason": v_reason,
            "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {v_odd} գործակից։",
        }
    else:
        tot_side = "Over" if pace >= 100.5 else "Under"
        safe_t = main_tot - 3.0 if tot_side == "Over" else main_tot + 3.0
        p_t = (1.0 - _norm_cdf((safe_t - tot) / w["nba_total_sigma"])) if tot_side == "Over" else _norm_cdf((safe_t - tot) / w["nba_total_sigma"])
        odd_t = _to_fair_odd(p_t)
        if odd_t < 1.50:
            safe_t = main_tot
            p_t = mtot["p_over"] if tot_side == "Over" else mtot["p_under"]
            odd_t = _to_fair_odd(p_t)
        verdict = {
            "code": f"NBA_{tot_side[0]}_{safe_t}", "pick": f"Հավասար խաղ • Տոտալ {tot_side} {safe_t}",
            "prob_pct": round(p_t * 100, 1), "fair_odd": odd_t,
            "confidence": "Միջին", "is_golden": False,
            "reason": f"Թիմերը մոտ են ուժերով (տարբերությունը՝ {abs(diff):.1f} մվ), ուստի առավել օբյեկտիվ է խաղալ տեմպի (Pace {pace:.1f}) և սպասվող {tot:.1f} տոտալի վրա։",
            "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {odd_t} գործակից։",
        }

    ev_markets = [
        {"code": verdict["code"], "label": f"★ {verdict['pick']}", "fair_odd": verdict["fair_odd"], "prob": round(verdict["prob_pct"] / 100.0, 4)},
        {"code": "1", "label": "1 (Տանտեր ML)", "fair_odd": _to_fair_odd(p1), "prob": round(p1, 4)},
        {"code": "2", "label": "2 (Հյուր ML)", "fair_odd": _to_fair_odd(p2), "prob": round(p2, 4)},
        {"code": "SP_H", "label": f"Ֆորա Տ ({main_sp:+.1f})", "fair_odd": mah["odd_home"], "prob": mah["p_home"]},
        {"code": "SP_A", "label": f"Ֆորա Հ ({-main_sp:+.1f})", "fair_odd": mah["odd_away"], "prob": mah["p_away"]},
        {"code": "TOT_O", "label": f"Տոտալ Over {main_tot}", "fair_odd": mtot["odd_over"], "prob": mtot["p_over"]},
        {"code": "TOT_U", "label": f"Տոտալ Under {main_tot}", "fair_odd": mtot["odd_under"], "prob": mtot["p_under"]},
    ]

    return {
        "mu_h": round(mu_h, 1), "mu_a": round(mu_a, 1), "pace": round(pace, 1), "exp_diff": round(diff, 1),
        "p1": round(p1, 4), "p2": round(p2, 4), "odd1": _to_fair_odd(p1), "odd2": _to_fair_odd(p2),
        "ah_line": main_sp, "p_ah_home": mah["p_home"], "p_ah_away": mah["p_away"],
        "odd_ah_home": mah["odd_home"], "odd_ah_away": mah["odd_away"], "ah_ladder": ah_ladder,
        "total_line": main_tot, "p_over": mtot["p_over"], "p_under": mtot["p_under"],
        "odd_over": mtot["odd_over"], "odd_under": mtot["odd_under"], "totals_ladder": totals_ladder,
        "team_totals": {"home_line": round(mu_h * 2) / 2, "away_line": round(mu_a * 2) / 2},
        "first_half": {"spread": round((-diff * 0.51) * 2) / 2, "total": round((tot * 0.505) * 2) / 2},
        "verdict": verdict, "ev_markets": ev_markets,
    }


def w_dict(w: ModelWeights) -> Dict[str, float]:
    return {
        "football_home_adv": w.football_home_adv, "dixon_coles_rho": w.dixon_coles_rho,
        "fatigue_impact": w.fatigue_impact, "lineup_impact_scale": w.lineup_impact_scale,
        "first_half_goal_share": w.first_half_goal_share, "nba_home_pts": w.nba_home_pts,
        "nba_b2b_penalty": w.nba_b2b_penalty, "nba_margin_sigma": w.nba_margin_sigma,
        "nba_total_sigma": w.nba_total_sigma, "version": w.version,
    }


def calc_tennis(m: MatchRecord) -> Dict[str, Any]:
    sh = (m.extra_metrics or {}).get("sharp") or {}
    nv1 = float(sh.get("nv_1") or 1.90)
    nv2 = float(sh.get("nv_2") or 1.90)
    p1 = round(1.0 / max(1.01, nv1), 4)
    p2 = round(1.0 / max(1.01, nv2), 4)
    src_lbl = sh.get("source") or "Sharp"
    fav_1 = nv1 <= nv2
    v_code = "1" if fav_1 else "2"
    v_odd = nv1 if fav_1 else nv2
    v_nm = m.home_team if fav_1 else m.away_team
    verdict = {
        "code": v_code, "pick": f"{v_nm} Հաղթանակ ({v_code})",
        "prob_pct": round((p1 if fav_1 else p2) * 100.0, 1),
        "fair_odd": round(v_odd, 2), "confidence": "Sharp", "is_golden": False,
        "reason": f"Մաքուր {src_lbl} շուկայական գիծ (առանց մարժայի)։",
        "value_rule": f"Ակցիա (-1.5%) ≥ {round(max(1.50, v_odd * 0.985), 2)} • Պլյուս (+1.5%) ≥ {round(max(1.50, v_odd * 1.015), 2)}։",
    }
    return {
        "p1": p1, "p2": p2, "odd1": round(nv1, 2), "odd2": round(nv2, 2),
        "verdict": verdict,
        "ev_markets": [
            {"code": "1", "label": f"⚡ {m.home_team} (1)", "fair_odd": round(nv1, 2), "prob": p1, "is_sharp": True},
            {"code": "2", "label": f"⚡ {m.away_team} (2)", "fair_odd": round(nv2, 2), "prob": p2, "is_sharp": True},
        ],
    }


def _auto_settle_bets_for_match(db: Session, match_id: str, sh: int, sa: int, corners_tot: Optional[float] = None, cards_tot: Optional[float] = None):
    open_bets = db.query(BetRecord).filter(BetRecord.match_id == match_id, BetRecord.status == "open").all()
    for b in open_bets:
        code = (b.pick_code or "").upper()
        won: Optional[bool] = None
        is_void = False
        if code == "1":
            won = sh > sa
        elif code == "X":
            won = sh == sa
        elif code == "2":
            won = sh < sa
        elif code == "1X":
            won = sh >= sa
        elif code == "X2":
            won = sa >= sh
        elif code in ("O2.5", "O25"):
            won = (sh + sa) > 2.5
        elif code in ("U2.5", "U25"):
            won = (sh + sa) < 2.5
        elif code.startswith("TOT_O_"):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                b.status, b.profit = _settle_handicap_half((sh + sa) - ln, b.stake, b.book_odd)
                continue
        elif code.startswith("TOT_U_"):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                b.status, b.profit = _settle_handicap_half(ln - (sh + sa), b.stake, b.book_odd)
                continue
        elif code.startswith("NBA_O_"):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                if (sh + sa) == ln:
                    is_void = True
                else:
                    won = (sh + sa) > ln
        elif code.startswith("NBA_U_"):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                if (sh + sa) == ln:
                    is_void = True
                else:
                    won = (sh + sa) < ln
        elif code.startswith(("NBA_SP_H_", "SP_H_", "AH_H_")):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                b.status, b.profit = _settle_handicap_half((sh - sa) + ln, b.stake, b.book_odd)
                continue
        elif code.startswith(("NBA_SP_A_", "SP_A_", "AH_A_")):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                b.status, b.profit = _settle_handicap_half((sa - sh) + ln, b.stake, b.book_odd)
                continue
        elif code.startswith("COR_O_") and corners_tot is not None:
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                won = corners_tot > ln
        elif code.startswith("COR_U_") and corners_tot is not None:
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                won = corners_tot < ln
        elif code.startswith("CRD_O_") and cards_tot is not None:
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                won = cards_tot > ln
        elif code.startswith("CRD_U_") and cards_tot is not None:
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                won = cards_tot < ln

        if is_void:
            b.status, b.profit = "void", 0.0
        elif won is not None:
            b.status = "won" if won else "lost"
            b.profit = round(b.stake * (b.book_odd - 1.0), 2) if won else round(-b.stake, 2)


def _apply_settlement(db: Session, m: MatchRecord, sh: int, sa: int, mh: float, ma: float):
    w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
    wd = w_dict(w)
    w.previous_snapshot = wd
    if m.sport == "football":
        pr = calc_football(m, wd)
        y1, yx, y2 = float(sh > sa), float(sh == sa), float(sh < sa)
        rps = 0.5 * ((pr["p1"] - y1) ** 2 + (pr["p1"] + pr["px"] - y1 - yx) ** 2)
        brier = ((pr["p1"] - y1) ** 2 + (pr["px"] - yx) ** 2 + (pr["p2"] - y2) ** 2) / 3.0
        ll = -math.log(max(0.01, pr["p1"] if y1 else (pr["px"] if yx else pr["p2"])))
        if AUTO_ADJUST_PARAMS_PER_MATCH:
            m.home_npxg = round(max(0.4, m.home_npxg + 0.08 * (0.75 * mh + 0.25 * sh - pr["lam_h"])), 2)
            m.away_npxg = round(max(0.4, m.away_npxg + 0.08 * (0.75 * ma + 0.25 * sa - pr["lam_a"])), 2)
        vt = "Բարձր դիսպերսիա (սառեցված)" if rps > 0.22 else "Ճշգրիտ կալիբրացիա"
        adj = "Արդյունքն ու RPS/Brier սխալը գրանցվեցին աուդիտում (Overfitting պաշտպանություն՝ պարամետրերը չեն փոխվում մեկ խաղից)։"
        ps, act = f"1X2: {pr['odd1']}/{pr['oddx']}/{pr['odd2']}", f"{sh}-{sa}"
    elif m.sport == "tennis":
        pr = calc_tennis(m)
        y1 = float(sh > sa)
        brier = rps = (pr["p1"] - y1) ** 2
        ll = -math.log(max(0.01, pr["p1"] if y1 else pr["p2"]))
        vt, adj = "Ավտո-փակված", "Թենիսի արդյունքը գրանցվեց (Sharp գիծ)։"
        ps, act = f"ML: {pr['odd1']}/{pr['odd2']}", f"{'P1' if sh > sa else 'P2'} հաղթ."
    else:
        pr = calc_nba(m, wd)
        y1 = float(sh > sa)
        brier = rps = (pr["p1"] - y1) ** 2
        ll = -math.log(max(0.01, pr["p1"] if y1 else pr["p2"]))
        margin_err = (sh - sa) - pr["exp_diff"]
        if AUTO_ADJUST_PARAMS_PER_MATCH and abs(margin_err) > 10.0:
            old_h = w.nba_home_pts
            w.nba_home_pts = round(max(1.2, min(4.2, old_h + max(-0.15, min(0.15, margin_err * 0.01)))), 2)
            vt, adj = "Սիստեմատիկ շեղում — շտկվեց", f"NBA տնային գործոնը՝ {old_h:.2f} → {w.nba_home_pts:.2f} pts։"
        elif abs(margin_err) > 10.0:
            vt = "Անակնկալ արդյունք (պաշտպանված)"
            adj = f"NBA շեղում ({margin_err:+.1f} մվ) գրանցվեց աուդիտում։ NBA Home (+{w.nba_home_pts:.2f}) սառեցված է՝ overfitting-ից խուսափելու համար։"
        else:
            vt, adj = "Ճշգրիտ կալիբրացիա", "NBA արդյունքն ավտոմատ գրանցվեց։"
        ps, act = f"ML: {pr['odd1']}/{pr['odd2']} | Spread {pr['ah_line']}", f"{sh}-{sa}"

    m.settled = True
    m.actual_home_score, m.actual_away_score = sh, sa
    w.version = round(w.version + 0.1, 1)
    _auto_settle_bets_for_match(db, m.id, sh, sa)
    db.add(CalibrationLog(
        match_id=m.id, sport=m.sport, league=m.league,
        match_label=f"{m.home_team} {sh}-{sa} {m.away_team} ({m.league})",
        pred_summary=ps, actual_summary=act, rps_score=round(rps, 4),
        brier_score=round(brier, 4), log_loss=round(ll, 4),
        verdict_type="adjusted" if "շտկվեց" in vt else "accurate", verdict_text=vt, adjustments=adj,
    ))


# =============================================================================
# 3. MULTI-SEASON QUANT STATE (PRIOR + OPPONENT-ADJUSTED RATINGS + ELO + MULTI-MARKET BACKTEST)
# =============================================================================
def _shot_xg_proxy(goals: float, shots: Optional[float], sot: Optional[float]) -> float:
    if shots is not None and sot is not None:
        shot_est = 0.28 * sot + 0.042 * max(0.0, shots - sot)
        return 0.48 * goals + 0.52 * shot_est
    return goals


async def _fetch_understat_all(client: httpx.AsyncClient, start_yr: int) -> Dict[str, Dict[str, Any]]:
    async def _one(lg: str):
        for yr in (start_yr, start_yr - 1):
            try:
                r = await client.get(f"https://understat.com/league/{lg}/{yr}", timeout=9.0)
                if r.status_code != 200:
                    continue
                m = re.search(r"teamsData\s*=\s*JSON\.parse\('([^']+)'\)", r.text)
                if not m:
                    continue
                raw = m.group(1).encode("utf-8").decode("unicode_escape")
                data = json.loads(raw)
                res = {}
                for _, team_obj in data.items():
                    title = team_obj.get("title", "")
                    hist = team_obj.get("history") or []
                    if not title or len(hist) < 3:
                        continue
                    rec = hist[-12:]
                    n = len(rec)
                    npxg = sum(float(x.get("npxG", 0)) for x in rec) / n
                    npxga = sum(float(x.get("npxGA", 0)) for x in rec) / n
                    ppda_vals = [float((x.get("ppda") or {}).get("att", 0)) / max(1.0, float((x.get("ppda") or {}).get("def", 1))) for x in rec]
                    res[norm_team(title)] = {"npxg": round(npxg, 2), "npxga": round(npxga, 2), "ppda": round(sum(ppda_vals) / len(ppda_vals), 1), "n": n}
                if res:
                    return res
            except Exception:
                continue
        return {}

    chunks = await asyncio.gather(*(_one(lg) for lg in UNDERSTAT_LEAGUES), return_exceptions=True)
    merged: Dict[str, Dict[str, Any]] = {}
    for ch in chunks:
        if isinstance(ch, dict):
            merged.update(ch)
    return merged


async def _fetch_season_csvs(client: httpx.AsyncClient, sc: str) -> Tuple[Dict[str, List[Dict[str, str]]], str]:
    urls = {k: f"https://www.football-data.co.uk/mmz4281/{sc}/{k}.csv" for k in FDATA_LEAGUES}
    resps = await asyncio.gather(*(client.get(u, timeout=12.0) for u in urls.values()), return_exceptions=True)
    parsed: Dict[str, List[Dict[str, str]]] = {}
    codes = []
    for code, r in zip(urls.keys(), resps):
        if isinstance(r, httpx.Response):
            codes.append(str(r.status_code))
            if r.status_code == 200 and len(r.text) > 200:
                rows = list(csv.DictReader(io.StringIO(r.text.lstrip("\ufeff"))))
                valid = [row for row in rows if row.get("HomeTeam") and row.get("AwayTeam") and row.get("FTHG") not in (None, "")]
                if valid:
                    parsed[code] = valid
        else:
            codes.append("err")
    return parsed, f"{sc}:{'/'.join(codes)}"


async def _fetch_fdata_dual_seasons(client: httpx.AsyncClient, curr_sc: str, prev_sc: str) -> Tuple[str, str, Dict[str, List[Dict[str, str]]], Dict[str, List[Dict[str, str]]], str]:
    (curr_csvs, curr_diag), (prev_csvs, prev_diag) = await asyncio.gather(
        _fetch_season_csvs(client, curr_sc),
        _fetch_season_csvs(client, prev_sc),
    )
    if curr_csvs:
        c_lbl = f"20{curr_sc[:2]}/20{curr_sc[2:]}"
        p_lbl = f"20{prev_sc[:2]}/20{prev_sc[2:]}" if prev_csvs else "—"
        return c_lbl, p_lbl, curr_csvs, prev_csvs, f"OK({curr_sc}+{prev_sc if prev_csvs else '0'})"
    if prev_csvs:
        return f"20{prev_sc[:2]}/20{prev_sc[2:]}", "—", prev_csvs, {}, f"OK({prev_sc})"
    return "—", "—", {}, {}, curr_diag


def _update_online_state(
    state: Dict[str, Dict[str, float]],
    ht: str, at: str,
    hg: float, ag: float,
    h_xg: float, a_xg: float,
    avg_g: float, home_adv: float,
    lr_xg: float = 0.095, k_elo: float = 20.0,
):
    sh = state.setdefault(ht, {"att": 1.0, "dfn": 1.0, "elo": 1500.0, "n": 0.0, "gf": 0.0, "ga": 0.0, "sot": 0.0, "cf": 0.0, "ca": 0.0, "cn": 0.0, "yf": 0.0, "ya": 0.0, "yn": 0.0})
    sa = state.setdefault(at, {"att": 1.0, "dfn": 1.0, "elo": 1500.0, "n": 0.0, "gf": 0.0, "ga": 0.0, "sot": 0.0, "cf": 0.0, "ca": 0.0, "cn": 0.0, "yf": 0.0, "ya": 0.0, "yn": 0.0})

    # Opponent-adjusted expected goals BEFORE this match
    exp_h = max(0.25, avg_g * sh["att"] * sa["dfn"] * home_adv)
    exp_a = max(0.22, avg_g * sa["att"] * sh["dfn"])

    # Multiplicative surprise update (opponent-adjusted!)
    err_h = max(-1.6, min(1.6, (h_xg - exp_h) / max(0.6, exp_h)))
    err_a = max(-1.6, min(1.6, (a_xg - exp_a) / max(0.6, exp_a)))

    sh["att"] = max(0.45, min(2.15, sh["att"] * math.exp(lr_xg * err_h)))
    sa["dfn"] = max(0.45, min(2.15, sa["dfn"] * math.exp(lr_xg * err_h)))
    sa["att"] = max(0.45, min(2.15, sa["att"] * math.exp(lr_xg * err_a)))
    sh["dfn"] = max(0.45, min(2.15, sh["dfn"] * math.exp(lr_xg * err_a)))

    # Mean-reversion tether (prevents drift over 38+ games)
    sh["att"] = 0.985 * sh["att"] + 0.015 * 1.0
    sh["dfn"] = 0.985 * sh["dfn"] + 0.015 * 1.0
    sa["att"] = 0.985 * sa["att"] + 0.015 * 1.0
    sa["dfn"] = 0.985 * sa["dfn"] + 0.015 * 1.0

    # Elo update with margin multiplier
    exp_e_h = 1.0 / (1.0 + 10.0 ** (-((sh["elo"] + 55.0) - sa["elo"]) / 400.0))
    act_h = 1.0 if hg > ag else (0.5 if hg == ag else 0.0)
    margin_mult = 1.0 + 0.25 * min(3.0, abs(hg - ag))
    delta = k_elo * margin_mult * (act_h - exp_e_h)
    sh["elo"] += delta
    sa["elo"] -= delta


def _build_prior_state(prev_csvs: Dict[str, List[Dict[str, str]]]) -> Tuple[Dict[str, Dict[str, Dict[str, float]]], Dict[str, float]]:
    priors_by_lg: Dict[str, Dict[str, Dict[str, float]]] = {}
    learned_home_adv: Dict[str, float] = {}

    for lcode, rows in prev_csvs.items():
        meta = FDATA_LEAGUES[lcode]
        avg_g = meta["avg_goals"]
        h_sum = a_sum = cnt = 0.0
        for r in rows:
            hg, ag = _safe_float(r.get("FTHG")), _safe_float(r.get("FTAG"))
            if hg is not None and ag is not None:
                h_sum += hg
                a_sum += ag
                cnt += 1.0
        ha_ratio = max(1.06, min(1.26, (h_sum / max(1.0, a_sum)) if cnt >= 40 else meta["home_adv"]))
        learned_home_adv[lcode] = round(0.65 * ha_ratio + 0.35 * meta["home_adv"], 3)

        st: Dict[str, Dict[str, float]] = {}
        for r in rows:
            hg, ag = _safe_float(r.get("FTHG")), _safe_float(r.get("FTAG"))
            if hg is None or ag is None:
                continue
            ht, at = norm_team(r["HomeTeam"]), norm_team(r["AwayTeam"])
            h_xg = _shot_xg_proxy(hg, _safe_float(r.get("HS")), _safe_float(r.get("HST")))
            a_xg = _shot_xg_proxy(ag, _safe_float(r.get("AS")), _safe_float(r.get("AST")))
            _update_online_state(st, ht, at, hg, ag, h_xg, a_xg, avg_g, learned_home_adv[lcode], lr_xg=0.08, k_elo=18.0)

        # Inter-season Bayesian regression toward mean (62% prior class + 38% league average)
        regressed: Dict[str, Dict[str, float]] = {}
        for tk, v in st.items():
            regressed[tk] = {
                "att": 0.62 * v["att"] + 0.38 * 1.0,
                "dfn": 0.62 * v["dfn"] + 0.38 * 1.0,
                "elo": 1500.0 + 0.72 * (v["elo"] - 1500.0),
                "n": 0.0, "gf": 0.0, "ga": 0.0, "sot": 0.0,
                "cf": 0.0, "ca": 0.0, "cn": 0.0, "yf": 0.0, "ya": 0.0, "yn": 0.0,
                "has_prior": 1.0,
            }
        priors_by_lg[lcode] = regressed
    return priors_by_lg, learned_home_adv


def _run_apex_engine_and_backtest(
    curr_csvs: Dict[str, List[Dict[str, str]]],
    prev_csvs: Dict[str, List[Dict[str, str]]],
    wd: Dict[str, float],
) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Any]]:
    priors_by_lg, learned_home_adv = _build_prior_state(prev_csvs)

    total_m = ev_bets = 0
    m_rps_sum = p_rps_sum = clv_sum = ev_profit = 0.0

    # Multi-market backtest accumulators
    ou_m = ou_bets = 0
    ou_m_brier = ou_p_brier = ou_profit = 0.0
    cor_m = cor_hits = 0
    cor_mae_sum = 0.0
    crd_m = crd_hits = 0
    crd_mae_sum = 0.0

    by_league_out = []
    live_team_stats: Dict[str, Dict[str, Any]] = {}

    # Seed Referee prior counts from previous season CSVs (Bayesian shrinkage, 0 look-ahead)
    ref_state: Dict[str, Dict[str, Any]] = {}
    for lcode_p, rows_p in (prev_csvs or {}).items():
        for r in rows_p:
            rname = (r.get("Referee") or "").strip()
            hy, ay = _safe_float(r.get("HY")), _safe_float(r.get("AY"))
            hr, ar = _safe_float(r.get("HR")) or 0.0, _safe_float(r.get("AR")) or 0.0
            if rname and hy is not None and ay is not None:
                rk = _norm_ref(rname)
                if rk:
                    rs = ref_state.setdefault(rk, {"name": rname, "cards": 0.0, "n": 0.0})
                    rs["cards"] += (hy + ay + hr + ar)
                    rs["n"] += 1.0

    for lcode, rows in curr_csvs.items():
        meta = FDATA_LEAGUES[lcode]
        avg_g = meta["avg_goals"]
        home_adv = learned_home_adv.get(lcode, meta["home_adv"])
        # Deep copy prior state for this league
        st: Dict[str, Dict[str, float]] = {k: dict(v) for k, v in (priors_by_lg.get(lcode) or {}).items()}

        lg_m = lg_ev_bets = 0
        lg_mrps = lg_prps = lg_clv = lg_profit = 0.0
        lg_ou_bets = 0
        lg_ou_profit = 0.0

        for r in rows:
            hg, ag = _safe_float(r.get("FTHG")), _safe_float(r.get("FTAG"))
            if hg is None or ag is None:
                continue
            ht, at = norm_team(r["HomeTeam"]), norm_team(r["AwayTeam"])
            hs, as_ = _safe_float(r.get("HS")), _safe_float(r.get("AS"))
            hst, ast = _safe_float(r.get("HST")), _safe_float(r.get("AST"))
            hc, ac = _safe_float(r.get("HC")), _safe_float(r.get("AC"))
            hy, ay = _safe_float(r.get("HY")), _safe_float(r.get("AY"))
            hr, ar = _safe_float(r.get("HR")) or 0.0, _safe_float(r.get("AR")) or 0.0
            h_xg, a_xg = _shot_xg_proxy(hg, hs, hst), _shot_xg_proxy(ag, as_, ast)

            psh = _safe_float(r.get("PSH") or r.get("B365H"))
            psd = _safe_float(r.get("PSD") or r.get("B365D"))
            psa = _safe_float(r.get("PSA") or r.get("B365A"))
            po25_odd = _safe_float(r.get("P>2.5") or r.get("B365>2.5"))
            pu25_odd = _safe_float(r.get("P<2.5") or r.get("B365<2.5"))

            # Promoted / new teams start slightly below league mean (att 0.92, dfn 1.08, elo 1435)
            sh = st.setdefault(ht, {"att": 0.92, "dfn": 1.08, "elo": 1435.0, "n": 0.0, "gf": 0.0, "ga": 0.0, "sot": 0.0, "cf": 0.0, "ca": 0.0, "cn": 0.0, "yf": 0.0, "ya": 0.0, "yn": 0.0, "has_prior": 0.0})
            sa = st.setdefault(at, {"att": 0.92, "dfn": 1.08, "elo": 1435.0, "n": 0.0, "gf": 0.0, "ga": 0.0, "sot": 0.0, "cf": 0.0, "ca": 0.0, "cn": 0.0, "yf": 0.0, "ya": 0.0, "yn": 0.0, "has_prior": 0.0})

            # Strict Walk-Forward Prediction BEFORE seeing this match's outcome
            min_n = min(sh["n"], sa["n"])
            ready = (min_n >= 3) or (min_n >= 1 and sh.get("has_prior") and sa.get("has_prior"))
            if ready and psh and psd and psa and psh > 1.01 and psd > 1.01 and psa > 1.01:
                lam_h = max(0.22, min(4.2, avg_g * sh["att"] * sa["dfn"] * home_adv))
                lam_a = max(0.20, min(3.8, avg_g * sa["att"] * sh["dfn"]))
                mat = _build_matrix(lam_h, lam_a, wd["dixon_coles_rho"], 7)

                dc_p1 = sum(mat[i][j] for i in range(8) for j in range(8) if i > j)
                dc_px = sum(mat[i][j] for i in range(8) for j in range(8) if i == j)
                dc_p2 = sum(mat[i][j] for i in range(8) for j in range(8) if i < j)
                e1, ex, e2 = _elo_1x2(sh["elo"], sa["elo"], home_elo_bonus=55.0)
                p1 = 0.62 * dc_p1 + 0.38 * e1
                px = 0.62 * dc_px + 0.38 * ex
                p2 = 0.62 * dc_p2 + 0.38 * e2
                st_p = p1 + px + p2
                p1, px, p2 = p1 / st_p, px / st_p, p2 / st_p

                y1, yx, y2 = float(hg > ag), float(hg == ag), float(hg < ag)
                m_rps = 0.5 * ((p1 - y1) ** 2 + (p1 + px - y1 - yx) ** 2)
                _pq = _strip_vig_probs([psh, psd, psa])
                q1, qx, q2 = _pq if _pq else ((1.0 / psh) / ((1.0 / psh) + (1.0 / psd) + (1.0 / psa)), (1.0 / psd) / ((1.0 / psh) + (1.0 / psd) + (1.0 / psa)), (1.0 / psa) / ((1.0 / psh) + (1.0 / psd) + (1.0 / psa)))
                p_rps = 0.5 * ((q1 - y1) ** 2 + (q1 + qx - y1 - yx) ** 2)

                # Anti-noise Quant Value Band: 3% to 14% edge, odd <= 3.60 (filters out injury/news traps)
                edges = [
                    (p1 * psh - 1.0, psh, y1, (p1 / q1 - 1.0) * 100.0),
                    (px * psd - 1.0, psd, yx, (px / qx - 1.0) * 100.0),
                    (p2 * psa - 1.0, psa, y2, (p2 / q2 - 1.0) * 100.0),
                ]
                best_edge, best_odd, best_won, best_clv = max(edges, key=lambda t: t[0])
                lg_clv += best_clv
                if 0.03 <= best_edge <= 0.14 and best_odd <= 3.60:
                    lg_ev_bets += 1
                    lg_profit += (best_odd - 1.0) if best_won else -1.0

                lg_m += 1
                lg_mrps += m_rps
                lg_prps += p_rps

                # O/U 2.5 Walk-Forward Backtest vs Pinnacle
                if po25_odd and pu25_odd and po25_odd > 1.01 and pu25_odd > 1.01:
                    p_o25 = _tot_single(mat, 2.5)
                    p_u25 = 1.0 - p_o25
                    y_o25 = 1.0 if (hg + ag) > 2.5 else 0.0
                    _pou = _strip_vig_probs([po25_odd, pu25_odd])
                    q_o25 = _pou[0] if _pou else ((1.0 / po25_odd) / ((1.0 / po25_odd) + (1.0 / pu25_odd)))
                    ou_m += 1
                    ou_m_brier += (p_o25 - y_o25) ** 2
                    ou_p_brier += (q_o25 - y_o25) ** 2
                    ou_edges = [(p_o25 * po25_odd - 1.0, po25_odd, y_o25), (p_u25 * pu25_odd - 1.0, pu25_odd, 1.0 - y_o25)]
                    oe, oodd, owon = max(ou_edges, key=lambda t: t[0])
                    if 0.03 <= oe <= 0.14 and oodd <= 2.60:
                        ou_bets += 1
                        lg_ou_bets += 1
                        prof = (oodd - 1.0) if owon else -1.0
                        ou_profit += prof
                        lg_ou_profit += prof

                # Corners Walk-Forward Accuracy (line 9.5)
                if hc is not None and ac is not None and sh["cn"] >= 3 and sa["cn"] >= 3:
                    pred_c = 0.55 * (sh["cf"] / sh["cn"]) + 0.45 * (sa["ca"] / sa["cn"]) + 0.55 * (sa["cf"] / sa["cn"]) + 0.45 * (sh["ca"] / sh["cn"])
                    act_c = hc + ac
                    cor_m += 1
                    cor_mae_sum += abs(pred_c - act_c)
                    if (pred_c > 9.5 and act_c > 9.5) or (pred_c <= 9.5 and act_c < 9.5):
                        cor_hits += 1

                # Cards v2 Walk-Forward Accuracy (line 4.5: Negative Binomial + Tight Spread + Derby + Bayesian Referee Index)
                if hy is not None and ay is not None and sh["yn"] >= 3 and sa["yn"] >= 3:
                    base_y = 0.55 * (sh["yf"] / sh["yn"]) + 0.45 * (sa["ya"] / sa["yn"]) + 0.55 * (sa["yf"] / sa["yn"]) + 0.45 * (sh["ya"] / sh["yn"])
                    rname_cur = (r.get("Referee") or "").strip()
                    ref_idx_wf = 1.0
                    if rname_cur:
                        rk_wf = _norm_ref(rname_cur)
                        rs_wf = ref_state.get(rk_wf)
                        if rs_wf and rs_wf["n"] >= 1:
                            lg_avg_c = 4.3
                            sm_avg = (rs_wf["cards"] + 12.0 * lg_avg_c) / (rs_wf["n"] + 12.0)
                            ref_idx_wf = sm_avg / lg_avg_c
                    is_d_wf = frozenset((ht, at)) in DERBY_PAIRS
                    c_mult_wf, _ = _cards_context_multiplier(lam_h, lam_a, is_derby=is_d_wf, ref_index=ref_idx_wf)
                    pred_y = base_y * c_mult_wf
                    p_crd_over = _nbinom_over(pred_y, 4.5, r=NB_CARDS_DISPERSION_R)
                    act_y = hy + ay + hr + ar
                    crd_m += 1
                    crd_mae_sum += abs(pred_y - act_y)
                    if (p_crd_over >= 0.50 and act_y > 4.5) or (p_crd_over < 0.50 and act_y < 4.5):
                        crd_hits += 1

            # Update online state AFTER match
            _update_online_state(st, ht, at, hg, ag, h_xg, a_xg, avg_g, home_adv, lr_xg=0.095, k_elo=20.0)
            sh["n"] += 1.0
            sa["n"] += 1.0
            sh["gf"] += hg
            sh["ga"] += ag
            sa["gf"] += ag
            sa["ga"] += hg
            sh["sot"] += (hst or 0.0)
            sa["sot"] += (ast or 0.0)
            if hc is not None and ac is not None:
                sh["cf"] += hc
                sh["ca"] += ac
                sh["cn"] += 1.0
                sa["cf"] += ac
                sa["ca"] += hc
                sa["cn"] += 1.0
            if hy is not None and ay is not None:
                sh["yf"] += (hy + hr)
                sh["ya"] += (ay + ar)
                sh["yn"] += 1.0
                sa["yf"] += (ay + ar)
                sa["ya"] += (hy + hr)
                sa["yn"] += 1.0
                rname_upd = (r.get("Referee") or "").strip()
                if rname_upd:
                    rk_u = _norm_ref(rname_upd)
                    if rk_u:
                        rs_u = ref_state.setdefault(rk_u, {"name": rname_upd, "cards": 0.0, "n": 0.0})
                        rs_u["cards"] += (hy + ay + hr + ar)
                        rs_u["n"] += 1.0

        # Export live team profiles for upcoming matches
        for tk, v in st.items():
            n = int(v["n"])
            if n == 0 and not v.get("has_prior"):
                continue
            live_team_stats[tk] = {
                "n": n,
                "att": round(v["att"] * avg_g, 2),
                "dfn": round(v["dfn"] * avg_g, 2),
                "elo": round(v["elo"], 0),
                "has_prior": bool(v.get("has_prior")),
                "league_home_adv": home_adv,
                "gf_pg": round(v["gf"] / max(1, n), 2),
                "ga_pg": round(v["ga"] / max(1, n), 2),
                "sot_pg": round(v["sot"] / max(1, n), 1),
                "cf_pg": round(v["cf"] / v["cn"], 2) if v["cn"] >= 3 else None,
                "ca_pg": round(v["ca"] / v["cn"], 2) if v["cn"] >= 3 else None,
                "yf_pg": round(v["yf"] / v["yn"], 2) if v["yn"] >= 3 else None,
                "ya_pg": round(v["ya"] / v["yn"], 2) if v["yn"] >= 3 else None,
            }

        if lg_m > 0:
            total_m += lg_m
            m_rps_sum += lg_mrps
            p_rps_sum += lg_prps
            clv_sum += lg_clv
            ev_bets += lg_ev_bets
            ev_profit += lg_profit
            by_league_out.append({
                "league": meta["code"], "name": meta["name"], "matches": lg_m,
                "home_adv": home_adv,
                "model_rps": round(lg_mrps / lg_m, 4), "pinnacle_rps": round(lg_prps / lg_m, 4),
                "ev_bets": lg_ev_bets, "ev_roi_pct": round((lg_profit / lg_ev_bets) * 100.0, 1) if lg_ev_bets else 0.0,
                "ou_bets": lg_ou_bets, "ou_roi_pct": round((lg_ou_profit / lg_ou_bets) * 100.0, 1) if lg_ou_bets else 0.0,
            })

    market_breakdown = {
        "ou25": {
            "matches": ou_m,
            "model_brier": round(ou_m_brier / ou_m, 4) if ou_m else 0.0,
            "pinnacle_brier": round(ou_p_brier / ou_m, 4) if ou_m else 0.0,
            "bets": ou_bets,
            "roi_pct": round((ou_profit / ou_bets) * 100.0, 1) if ou_bets else 0.0,
        },
        "corners": {
            "matches": cor_m,
            "mae": round(cor_mae_sum / cor_m, 2) if cor_m else 0.0,
            "hit_rate_pct": round((cor_hits / cor_m) * 100.0, 1) if cor_m else 0.0,
        },
        "cards": {
            "matches": crd_m,
            "mae": round(crd_mae_sum / crd_m, 2) if crd_m else 0.0,
            "hit_rate_pct": round((crd_hits / crd_m) * 100.0, 1) if crd_m else 0.0,
        },
    }

    bt_summary = {
        "total_matches": total_m,
        "model_rps": round(m_rps_sum / total_m, 4) if total_m else 0.0,
        "pinnacle_rps": round(p_rps_sum / total_m, 4) if total_m else 0.0,
        "avg_clv_pct": round(clv_sum / total_m, 2) if total_m else 0.0,
        "ev_bets": ev_bets,
        "ev_roi_pct": round((ev_profit / ev_bets) * 100.0, 1) if ev_bets else 0.0,
        "by_league": by_league_out,
        "market_breakdown": market_breakdown,
    }
    # Export Bayesian-smoothed Referee Index map for upcoming football fixtures
    FDATA_REF_STATS.clear()
    for rk, rv in ref_state.items():
        if rv["n"] >= 3:
            lg_avg_c = 4.30
            sm_avg = (rv["cards"] + 12.0 * lg_avg_c) / (rv["n"] + 12.0)
            FDATA_REF_STATS[rk] = {
                "name": rv["name"],
                "matches": int(rv["n"]),
                "avg_cards": round(rv["cards"] / rv["n"], 2),
                "ref_index": round(max(0.82, min(1.24, sm_avg / lg_avg_c)), 3),
            }
    SYNC_META["fdata_referees"] = len(FDATA_REF_STATS)
    return live_team_stats, bt_summary


def _parse_espn_standings(payload: Dict[str, Any], avg_g: float) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    groups = payload.get("children") or [payload]
    for grp in groups:
        entries = (grp.get("standings") or {}).get("entries") or []
        for ent in entries:
            tname = (ent.get("team") or {}).get("displayName", "")
            if not tname:
                continue
            stats_map = {s.get("name"): _safe_float(s.get("value")) for s in (ent.get("stats") or [])}
            gp = stats_map.get("gamesPlayed") or 0.0
            gf = stats_map.get("pointsFor")
            ga = stats_map.get("pointsAgainst")
            if gp >= 1 and gf is not None and ga is not None:
                att = round((gf + 3.5 * avg_g) / (gp + 3.5), 2)
                dfn = round((ga + 3.5 * avg_g) / (gp + 3.5), 2)
                out[norm_team(tname)] = {"n": int(gp), "att": att, "dfn": dfn, "gf_pg": round(gf / gp, 2), "ga_pg": round(ga / gp, 2)}
    return out


async def _fetch_espn_league(client: httpx.AsyncClient, meta: Dict[str, Any], today: date, extra_dates: Optional[List[str]] = None):
    slug = meta["slug"]
    sb_url = f"https://site.api.espn.com/apis/site/v2/sports/soccer/{slug}/scoreboard"
    st_url = f"https://site.api.espn.com/apis/v2/sports/soccer/{slug}/standings"
    day_set = {(today + timedelta(days=d)).strftime("%Y%m%d") for d in (-4, -3, -2, -1, 0, 1, 2, 3, 4)}
    for ed in (extra_dates or [])[:4]:
        day_set.add(ed)
    day_strs = sorted(day_set)
    reqs = [client.get(sb_url, timeout=12.0), client.get(st_url, timeout=12.0)] + [
        client.get(sb_url, params={"dates": ds}, timeout=12.0) for ds in day_strs
    ]
    resps = await asyncio.gather(*reqs, return_exceptions=True)

    ok = False
    diag = "err"
    standings_map: Dict[str, Dict[str, Any]] = {}
    events_by_id: Dict[str, Dict[str, Any]] = {}

    if isinstance(resps[0], httpx.Response):
        diag = str(resps[0].status_code)
        if resps[0].status_code == 200:
            ok = True
            for ev in (resps[0].json().get("events") or []):
                if ev.get("id"):
                    events_by_id[str(ev["id"])] = ev
    if isinstance(resps[1], httpx.Response) and resps[1].status_code == 200:
        ok = True
        standings_map = _parse_espn_standings(resps[1].json(), meta["avg_goals"])
    for r in resps[2:]:
        if isinstance(r, httpx.Response) and r.status_code == 200:
            ok = True
            for ev in (r.json().get("events") or []):
                if ev.get("id"):
                    events_by_id[str(ev["id"])] = ev

    return meta, ok, diag, list(events_by_id.values()), standings_map


def _strip_vig_probs(odds_list: List[float]) -> Optional[List[float]]:
    """Power Method devigging: solves sum((1/o)^k) = 1 via bisection (eliminates favorite-longshot bias)."""
    valid = [float(o) for o in odds_list if o and float(o) > 1.01]
    if len(valid) != len(odds_list):
        return None
    implied = [1.0 / o for o in valid]
    total = sum(implied)
    if total <= 0:
        return None
    if total <= 1.0:
        return [p / total for p in implied]
    lo, hi = 1.0, 20.0
    for _ in range(48):
        mid = 0.5 * (lo + hi)
        s = sum(p ** mid for p in implied)
        if s > 1.0:
            lo = mid
        else:
            hi = mid
        if abs(s - 1.0) < 1e-8:
            break
    k = 0.5 * (lo + hi)
    probs = [p ** k for p in implied]
    sp = sum(probs) or 1.0
    return [p / sp for p in probs]


def _strip_vig(odds_list: List[float]) -> List[float]:
    probs = _strip_vig_probs(odds_list)
    if not probs:
        return odds_list
    return [round(1.0 / p, 2) for p in probs]


def _blend_sharp_no_vig(
    pin_odds: Optional[List[float]],
    bf_odds: Optional[List[float]],
    w_pin: float = 0.60,
    w_bf: float = 0.40,
) -> Tuple[Optional[List[float]], Optional[List[float]], str]:
    p_pin = _strip_vig_probs(pin_odds) if pin_odds else None
    p_bf = _strip_vig_probs(bf_odds) if bf_odds else None
    if p_pin and p_bf and len(p_pin) == len(p_bf):
        raw = [w_pin * a + w_bf * b for a, b in zip(p_pin, p_bf)]
        s = sum(raw) or 1.0
        probs = [x / s for x in raw]
        return [round(1.0 / p, 2) for p in probs], probs, "Pin+BF 60/40"
    if p_pin:
        return [round(1.0 / p, 2) for p in p_pin], p_pin, "Pinnacle"
    if p_bf:
        return [round(1.0 / p, 2) for p in p_bf], p_bf, "Betfair"
    return None, None, ""


async def _fetch_sharp_odds_for_leagues(client: httpx.AsyncClient, active_leagues: List[str]) -> Tuple[Dict[Tuple[str, str], Dict[str, Any]], str, str]:
    if not THE_ODDS_API_KEY:
        return {}, "անջատված", "—"
    targets = [(lg, ODDS_API_SPORT_MAP[lg]) for lg in active_leagues if lg in ODDS_API_SPORT_MAP]
    if not targets:
        return {}, "սպասում է", SYNC_META.get("sharp_remaining", "—")

    async def _one(lg: str, skey: str):
        try:
            r = await client.get(
                f"https://api.the-odds-api.com/v4/sports/{skey}/odds",
                params={
                    "apiKey": THE_ODDS_API_KEY,
                    "bookmakers": LINE_SHOP_BOOKMAKERS,
                    "markets": SHARP_MARKETS,
                    "oddsFormat": "decimal",
                },
                timeout=12.0,
            )
            rem = r.headers.get("x-requests-remaining", "")
            if r.status_code != 200:
                return lg, [], str(r.status_code), rem
            return lg, r.json() if isinstance(r.json(), list) else [], "200", rem
        except Exception:
            return lg, [], "err", ""

    res = await asyncio.gather(*(_one(lg, sk) for lg, sk in targets))
    sharp_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
    last_rem = SYNC_META.get("sharp_remaining", "—")
    ok_any = False
    last_code = "err"

    min_rem_int: Optional[int] = None
    for lg, events, code, rem in res:
        if rem:
            rs = str(rem).strip()
            if rs.isdigit():
                ri = int(rs)
                if min_rem_int is None or ri < min_rem_int:
                    min_rem_int = ri
                    last_rem = rs
            elif min_rem_int is None:
                last_rem = rs
        if code == "200":
            ok_any = True
            last_code = "OK"
        elif not ok_any:
            last_code = code
        for ev in events:
            ht_raw = ev.get("home_team") or ""
            at_raw = ev.get("away_team") or ""
            if not ht_raw or not at_raw:
                continue
            hk, ak = norm_team(ht_raw), norm_team(at_raw)
            bks = {b.get("key"): b for b in (ev.get("bookmakers") or [])}
            pin = bks.get("pinnacle")
            bf = bks.get("betfair_ex_eu") or bks.get("betfair_ex_uk")
            src_bk = pin or bf
            if not src_bk:
                continue

            def _extract_bk(bk_obj):
                if not bk_obj:
                    return {}
                mk_map = {m.get("key"): m.get("outcomes") or [] for m in (bk_obj.get("markets") or [])}
                out = {}
                h2h = mk_map.get("h2h") or []
                for o in h2h:
                    nm, pr = (o.get("name") or "").strip(), _safe_float(o.get("price"))
                    if not pr:
                        continue
                    if norm_team(nm) == hk or nm == ht_raw:
                        out["o1"] = pr
                    elif norm_team(nm) == ak or nm == at_raw:
                        out["o2"] = pr
                    elif nm.lower() in ("draw", "tie"):
                        out["ox"] = pr
                tots = mk_map.get("totals") or []
                alt_tots: Dict[float, Dict[str, Any]] = {}
                for o in tots:
                    nm, pr, pt = (o.get("name") or "").lower(), _safe_float(o.get("price")), _safe_float(o.get("point"))
                    if not pr or pt is None:
                        continue
                    if lg != "NBA" and abs(pt - 2.5) < 0.01:
                        if nm == "over":
                            out["o25"] = pr
                        elif nm == "under":
                            out["u25"] = pr
                    elif nm in ("over", "under"):
                        pk = round(pt, 2)
                        alt_tots.setdefault(pk, {"pt": pt})["o" if nm == "over" else "u"] = pr
                comp_tots = [d for d in alt_tots.values() if "o" in d and "u" in d]
                if comp_tots:
                    chosen_t = min(comp_tots, key=lambda d: abs(d["pt"] - 2.5)) if lg != "NBA" else comp_tots[0]
                    out["tot_line"], out["o_tot"], out["u_tot"] = chosen_t["pt"], chosen_t["o"], chosen_t["u"]

                sps = mk_map.get("spreads") or []
                sp_pairs: Dict[float, Dict[str, Any]] = {}
                for o in sps:
                    nm, pr, pt = (o.get("name") or "").strip(), _safe_float(o.get("price")), _safe_float(o.get("point"))
                    if not pr or pt is None:
                        continue
                    if norm_team(nm) == hk or nm == ht_raw:
                        pk = round(pt, 2)
                        sp_pairs.setdefault(pk, {"pt": pt})["h"] = pr
                    elif norm_team(nm) == ak or nm == at_raw:
                        pk = round(-pt, 2)
                        sp_pairs.setdefault(pk, {"pt": -pt})["a"] = pr
                comp_sps = [d for d in sp_pairs.values() if "h" in d and "a" in d]
                if comp_sps:
                    out["sp_line"], out["sp_h"], out["sp_a"] = comp_sps[0]["pt"], comp_sps[0]["h"], comp_sps[0]["a"]
                return out

            pin_d = _extract_bk(pin)
            bf_d = _extract_bk(bf)
            if not pin_d and not bf_d:
                continue

            pin_h2h = ([pin_d["o1"], pin_d["ox"], pin_d["o2"]] if (pin_d.get("o1") and pin_d.get("ox") and pin_d.get("o2"))
                       else ([pin_d["o1"], pin_d["o2"]] if (pin_d.get("o1") and pin_d.get("o2") and lg == "NBA") else None))
            bf_h2h = ([bf_d["o1"], bf_d["ox"], bf_d["o2"]] if (bf_d.get("o1") and bf_d.get("ox") and bf_d.get("o2"))
                      else ([bf_d["o1"], bf_d["o2"]] if (bf_d.get("o1") and bf_d.get("o2") and lg == "NBA") else None))
            nv_h2h, pr_h2h, src_h2h = _blend_sharp_no_vig(pin_h2h, bf_h2h, 0.60, 0.40)

            pin_ou25 = [pin_d["o25"], pin_d["u25"]] if (pin_d.get("o25") and pin_d.get("u25")) else None
            bf_ou25 = [bf_d["o25"], bf_d["u25"]] if (bf_d.get("o25") and bf_d.get("u25")) else None
            nv_ou25, _, src_ou25 = _blend_sharp_no_vig(pin_ou25, bf_ou25, 0.60, 0.40)

            pin_nbat = [pin_d["o_tot"], pin_d["u_tot"]] if (pin_d.get("o_tot") and pin_d.get("u_tot")) else None
            bf_nbat = [bf_d["o_tot"], bf_d["u_tot"]] if (bf_d.get("o_tot") and bf_d.get("u_tot") and (not pin_d.get("tot_line") or pin_d.get("tot_line") == bf_d.get("tot_line"))) else None
            nv_nbat, _, src_nbat = _blend_sharp_no_vig(pin_nbat, bf_nbat, 0.60, 0.40)

            pin_sp = [pin_d["sp_h"], pin_d["sp_a"]] if (pin_d.get("sp_h") and pin_d.get("sp_a")) else None
            bf_sp = [bf_d["sp_h"], bf_d["sp_a"]] if (bf_d.get("sp_h") and bf_d.get("sp_a") and (pin_d.get("sp_line") is None or pin_d.get("sp_line") == bf_d.get("sp_line"))) else None
            nv_sp, _, src_sp = _blend_sharp_no_vig(pin_sp, bf_sp, 0.60, 0.40)

            if not nv_h2h and not nv_ou25 and not nv_nbat and not nv_sp:
                continue

            src_lbl = src_h2h or src_sp or src_ou25 or src_nbat or "Pinnacle"
            rec: Dict[str, Any] = {
                "source": src_lbl,
                "pin": pin_d,
                "bf": bf_d,
            }
            if nv_h2h and pr_h2h:
                if len(nv_h2h) == 3:
                    rec["nv_1"], rec["nv_x"], rec["nv_2"] = nv_h2h[0], nv_h2h[1], nv_h2h[2]
                    p1x = min(0.98, pr_h2h[0] + pr_h2h[1])
                    px2 = min(0.98, pr_h2h[2] + pr_h2h[1])
                    rec["nv_1x"] = round(1.0 / p1x, 2) if p1x > 0.05 else None
                    rec["nv_x2"] = round(1.0 / px2, 2) if px2 > 0.05 else None
                else:
                    rec["nv_1"], rec["nv_2"] = nv_h2h[0], nv_h2h[1]
            if nv_ou25:
                rec["nv_o25"], rec["nv_u25"] = nv_ou25[0], nv_ou25[1]
            if nv_nbat:
                rec["tot_line"] = pin_d.get("tot_line") or bf_d.get("tot_line")
                rec["nv_o_tot"], rec["nv_u_tot"] = nv_nbat[0], nv_nbat[1]
            if nv_sp:
                rec["sp_line"] = pin_d.get("sp_line") if pin_d.get("sp_line") is not None else bf_d.get("sp_line")
                rec["nv_sp_h"], rec["nv_sp_a"] = nv_sp[0], nv_sp[1]

            # Quant v23 Line Shopping: find Best Available Soft Odd across all 10 EU bookmakers vs Sharp No-Vig
            best_lines: Dict[str, Dict[str, Any]] = {}
            fair_lookup = {
                "1": rec.get("nv_1"), "X": rec.get("nv_x"), "2": rec.get("nv_2"),
                "O2.5": rec.get("nv_o25"), "U2.5": rec.get("nv_u25"),
                "SP_H": rec.get("nv_sp_h"), "SP_A": rec.get("nv_sp_a"),
                "TOT_O": rec.get("nv_o_tot"), "TOT_U": rec.get("nv_u_tot"),
            }
            for bk_key, bk_obj in bks.items():
                bd = _extract_bk(bk_obj)
                bk_lbl = BOOKIE_SHORT_NAMES.get(bk_key, bk_obj.get("title") or bk_key)
                cand_pairs = [
                    ("1", bd.get("o1")), ("X", bd.get("ox")), ("2", bd.get("o2")),
                    ("O2.5", bd.get("o25")), ("U2.5", bd.get("u25")),
                ]
                if rec.get("sp_line") is not None and bd.get("sp_line") is not None and abs(float(bd["sp_line"]) - float(rec["sp_line"])) < 0.01:
                    cand_pairs.extend([("SP_H", bd.get("sp_h")), ("SP_A", bd.get("sp_a"))])
                if rec.get("tot_line") is not None and bd.get("tot_line") is not None and abs(float(bd["tot_line"]) - float(rec["tot_line"])) < 0.01:
                    cand_pairs.extend([("TOT_O", bd.get("o_tot")), ("TOT_U", bd.get("u_tot"))])
                for ck, odd_v in cand_pairs:
                    fair_v = fair_lookup.get(ck)
                    if not odd_v or not fair_v or odd_v <= 1.05 or fair_v <= 1.02:
                        continue
                    prev_best = best_lines.get(ck)
                    if not prev_best or odd_v > prev_best["odd"]:
                        ev_pct = round(((1.0 / float(fair_v)) * float(odd_v) - 1.0) * 100.0, 2)
                        best_lines[ck] = {"odd": round(float(odd_v), 2), "book": bk_lbl, "fair": float(fair_v), "ev_pct": ev_pct}
            rec["best_lines"] = best_lines
            sharp_map[(hk, ak)] = rec

    return sharp_map, last_code, last_rem


async def _fetch_active_tennis_odds(client: httpx.AsyncClient, allow_odds: bool = True) -> Tuple[List[Dict[str, Any]], int, str]:
    """Discover active 500/1000/GS tennis keys via free /v4/sports (0 cr), fetch h2h odds (1 cr/tournament)."""
    if not THE_ODDS_API_KEY:
        return [], 0, ""
    last_rem = ""
    try:
        sr = await client.get(f"https://api.the-odds-api.com/v4/sports", params={"apiKey": THE_ODDS_API_KEY}, timeout=10.0)
        last_rem = sr.headers.get("x-requests-remaining", "") or last_rem
        if sr.status_code != 200 or not isinstance(sr.json(), list):
            return [], 0, last_rem
        act_keys = [
            s["key"] for s in sr.json()
            if s.get("active") and not s.get("has_outrights") and s.get("key") in TENNIS_MAJOR_KEYS
        ]
    except Exception:
        return [], 0, last_rem
    if not act_keys or not allow_odds:
        return [], len(act_keys), last_rem

    async def _one_t(skey: str):
        try:
            r = await client.get(
                f"https://api.the-odds-api.com/v4/sports/{skey}/odds",
                params={"apiKey": THE_ODDS_API_KEY, "bookmakers": "pinnacle,betfair_ex_eu,betfair_ex_uk", "markets": "h2h", "oddsFormat": "decimal"},
                timeout=12.0,
            )
            rem = r.headers.get("x-requests-remaining", "")
            if r.status_code != 200 or not isinstance(r.json(), list):
                return skey, [], rem
            return skey, r.json(), rem
        except Exception:
            return skey, [], ""

    res = await asyncio.gather(*(_one_t(k) for k in act_keys))
    out_evs: List[Dict[str, Any]] = []
    min_rem: Optional[int] = int(last_rem) if last_rem.isdigit() else None
    for skey, evs, rem in res:
        if rem and str(rem).strip().isdigit():
            ri = int(str(rem).strip())
            if min_rem is None or ri < min_rem:
                min_rem = ri
                last_rem = str(ri)
        for ev in evs:
            p1, p2 = (ev.get("home_team") or "").strip(), (ev.get("away_team") or "").strip()
            if not p1 or not p2:
                continue
            bks = {b.get("key"): b for b in (ev.get("bookmakers") or [])}
            def _h2h(bk_obj):
                if not bk_obj:
                    return None
                mk = next((m.get("outcomes") or [] for m in (bk_obj.get("markets") or []) if m.get("key") == "h2h"), [])
                o1 = o2 = None
                for o in mk:
                    nm, pr = (o.get("name") or "").strip(), _safe_float(o.get("price"))
                    if not pr:
                        continue
                    if nm == p1 or _player_match(nm, p1):
                        o1 = pr
                    elif nm == p2 or _player_match(nm, p2):
                        o2 = pr
                return [o1, o2] if (o1 and o2) else None
            nv, _, src_lbl = _blend_sharp_no_vig(_h2h(bks.get("pinnacle")), _h2h(bks.get("betfair_ex_eu") or bks.get("betfair_ex_uk")), 0.60, 0.40)
            if not nv or len(nv) != 2:
                continue
            out_evs.append({
                "id": re.sub(r"[^a-zA-Z0-9_-]", "_", str(ev.get("id") or f"{skey}_{p1}_{p2}"))[:48],
                "sport_key": skey,
                "tour": "ATP" if skey.startswith("tennis_atp_") else "WTA",
                "league_label": TENNIS_MAJOR_KEYS[skey],
                "commence_time": ev.get("commence_time") or "",
                "p1": p1, "p2": p2,
                "nv_1": nv[0], "nv_2": nv[1], "source": src_lbl,
            })
    return out_evs, len(act_keys), last_rem


async def _fetch_espn_tennis_results(client: httpx.AsyncClient, tours: List[str], today: date) -> List[Dict[str, Any]]:
    """Fetch completed ATP/WTA singles results from ESPN (0 credits) for auto-settlement."""
    if not tours:
        return []
    days = [(today + timedelta(days=d)).strftime("%Y%m%d") for d in (-3, -2, -1, 0, 1)]
    reqs = [(tr, client.get(f"https://site.api.espn.com/apis/site/v2/sports/tennis/{tr}/scoreboard", params={"dates": ds}, timeout=10.0)) for tr in tours for ds in days]
    resps = await asyncio.gather(*(r for _, r in reqs), return_exceptions=True)
    completed: List[Dict[str, Any]] = []
    seen = set()
    for (tr, _), resp in zip(reqs, resps):
        if isinstance(resp, Exception) or getattr(resp, "status_code", 0) != 200:
            continue
        try:
            data = resp.json()
        except Exception:
            continue
        for ev in (data.get("events") or []):
            for grp in (ev.get("groupings") or []):
                ginfo = grp.get("grouping") or {}
                gslug = str(ginfo.get("slug") or ginfo.get("displayName") or "").lower()
                if gslug and "singles" not in gslug:
                    continue
                for comp in (grp.get("competitions") or []):
                    st_type = (comp.get("status") or {}).get("type") or {}
                    if not st_type.get("completed"):
                        continue
                    cid = comp.get("id")
                    if cid in seen:
                        continue
                    seen.add(cid)
                    comps = comp.get("competitors") or []
                    if len(comps) != 2:
                        continue
                    n1 = (comps[0].get("athlete") or {}).get("displayName") or ""
                    n2 = (comps[1].get("athlete") or {}).get("displayName") or ""
                    if not n1 or not n2:
                        continue
                    desc = f"{st_type.get('description', '')} {st_type.get('detail', '')}".lower()
                    is_void = any(k in desc for k in ("walkover", "cancel", "postpon", "default"))
                    w1 = bool(comps[0].get("winner"))
                    w2 = bool(comps[1].get("winner"))
                    if not is_void and w1 == w2:
                        continue
                    completed.append({"tour": tr.upper(), "p1": n1, "p2": n2, "winner": n1 if w1 else n2, "is_void": is_void})
    return completed


def _settle_tennis_matches_from_results(db: Session, open_tennis: List[MatchRecord], results: List[Dict[str, Any]]) -> int:
    settled_n = 0
    for m in open_tennis:
        if m.settled:
            continue
        for r in results:
            if r.get("tour") and m.league != r["tour"]:
                continue
            fwd = _player_match(m.home_team, r["p1"]) and _player_match(m.away_team, r["p2"])
            rev = _player_match(m.home_team, r["p2"]) and _player_match(m.away_team, r["p1"])
            if not (fwd or rev):
                continue
            if r.get("is_void"):
                m.settled = True
                for b in db.query(BetRecord).filter(BetRecord.match_id == m.id, BetRecord.status == "open").all():
                    b.status, b.profit = "void", 0.0
                settled_n += 1
                break
            p1_won = _player_match(m.home_team, r["winner"])
            _apply_settlement(db, m, 1 if p1_won else 0, 0 if p1_won else 1, 1.0 if p1_won else 0.0, 0.0 if p1_won else 1.0)
            settled_n += 1
            break
    return settled_n


async def _fetch_nba(client: httpx.AsyncClient, today: date):
    if not BALLDONTLIE_API_KEY:
        return "off", [], [], []
    h = {"Authorization": BALLDONTLIE_API_KEY}
    try:
        r_up, r_hi, r_inj = await asyncio.gather(
            client.get("https://api.balldontlie.io/v1/games", params={"start_date": today.isoformat(), "end_date": (today + timedelta(days=3)).isoformat(), "per_page": 50}, headers=h, timeout=14.0),
            client.get("https://api.balldontlie.io/v1/games", params={"start_date": (today - timedelta(days=12)).isoformat(), "end_date": today.isoformat(), "per_page": 100}, headers=h, timeout=14.0),
            client.get("https://api.balldontlie.io/v1/player_injuries", params={"per_page": 100}, headers=h, timeout=10.0),
        )
        up = r_up.json().get("data", []) if r_up.status_code == 200 else []
        hi = r_hi.json().get("data", []) if r_hi.status_code == 200 else []
        inj = r_inj.json().get("data", []) if r_inj.status_code == 200 else []
        return str(r_up.status_code), up, hi, inj
    except Exception:
        return "err", [], [], []


async def sync_live_apis(run_backtest: bool = False, force_sharp: bool = False) -> str:
    global SYNC_LOCK
    if SYNC_LOCK is None:
        SYNC_LOCK = asyncio.Lock()
    async with SYNC_LOCK:
        return await _sync_live_apis_impl(run_backtest=run_backtest, force_sharp=force_sharp)


async def _sync_live_apis_impl(run_backtest: bool = False, force_sharp: bool = False) -> str:
    global FDATA_TEAM_STATS, UNDERSTAT_STATS
    db = SessionLocal()
    nba_n = fb_n = auto_settled = espn_ok = 0
    today = date.today()
    start_yr, curr_sc, prev_sc = _current_season_codes(today)

    try:
        db.query(MatchRecord).filter(MatchRecord.id.like("demo-%")).delete(synchronize_session=False)
        # Collect dates of any unsettled past football matches (up to 14 days back) for ESPN auto-settlement
        now_yvn_pre = datetime.now(YEREVAN_TZ)
        catchup_by_lg: Dict[str, List[str]] = {}
        for um in db.query(MatchRecord).filter(MatchRecord.sport == "football", MatchRecord.settled == False).all():
            hrs = _parse_kickoff_hours(um.kickoff_time, now_yvn_pre)
            if hrs is not None and -336.0 <= hrs <= -3.0:
                m_re = re.search(r"(\d{1,2})\.(\d{1,2})", um.kickoff_time or "")
                if m_re:
                    dd, mm = int(m_re.group(1)), int(m_re.group(2))
                    yr = now_yvn_pre.year - (1 if (mm == 12 and now_yvn_pre.month == 1) else 0)
                    try:
                        ds = date(yr, mm, dd).strftime("%Y%m%d")
                        if ds not in catchup_by_lg.setdefault(um.league, []):
                            catchup_by_lg[um.league].append(ds)
                    except Exception:
                        pass
        async with httpx.AsyncClient(headers=BROWSER_HEADERS, follow_redirects=True) as client:
            tasks = [
                _fetch_nba(client, today),
                _fetch_fdata_dual_seasons(client, curr_sc, prev_sc),
                _fetch_understat_all(client, start_yr),
            ] + [_fetch_espn_league(client, lg, today, extra_dates=catchup_by_lg.get(lg["code"])) for lg in ESPN_LEAGUES]
            results = await asyncio.gather(*tasks)

        nba_st, nba_up, nba_hi, nba_inj = results[0]
        fdata_season, fdata_prior, curr_csvs, prev_csvs, fdata_diag = results[1]
        understat_data = results[2]
        espn_results = results[3:]

        SYNC_META["nba_http"] = nba_st
        SYNC_META["fdata_diag"] = fdata_diag
        if understat_data:
            UNDERSTAT_STATS = understat_data
            SYNC_META["understat_teams"] = len(UNDERSTAT_STATS)

        if curr_csvs:
            w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
            FDATA_TEAM_STATS, bt = _run_apex_engine_and_backtest(curr_csvs, prev_csvs, w_dict(w))
            _refresh_league_edge_map(bt.get("by_league") or [])
            SYNC_META["fdata_teams"] = len(FDATA_TEAM_STATS)
            SYNC_META["fdata_season"] = fdata_season
            SYNC_META["fdata_prior"] = fdata_prior
            latest_bt = db.query(BacktestRun).order_by(BacktestRun.id.desc()).first()
            needs_v8_bt = (latest_bt is None) or (not latest_bt.market_breakdown)
            if (run_backtest or needs_v8_bt) and bt["total_matches"] > 0:
                db.add(BacktestRun(
                    season_label=f"{fdata_season} (+Prior {fdata_prior})" if fdata_prior != "—" else fdata_season,
                    total_matches=bt["total_matches"],
                    model_rps=bt["model_rps"], pinnacle_rps=bt["pinnacle_rps"],
                    avg_clv_pct=bt["avg_clv_pct"], ev_bets=bt["ev_bets"],
                    ev_roi_pct=bt["ev_roi_pct"], by_league=bt["by_league"],
                    market_breakdown=bt["market_breakdown"],
                ))

        # --- 1. NBA SYNC ---
        inj_by_team: Dict[int, List[Dict[str, str]]] = {}
        for item in nba_inj:
            pl = item.get("player") or {}
            tid = pl.get("team_id")
            if tid:
                inj_by_team.setdefault(tid, []).append({
                    "name": f"{pl.get('first_name','')} {pl.get('last_name','')}".strip(),
                    "status": item.get("status", "Out"),
                    "desc": (item.get("description") or "")[:90],
                })

        nba_hist: Dict[int, List[Dict[str, Any]]] = {}
        for g in nba_hi:
            if g.get("status") == "Final" and (g.get("home_team_score") or 0) > 0:
                gd_s = (g.get("date") or "")[:10]
                hid, aid = g["home_team"]["id"], g["visitor_team"]["id"]
                hs, as_ = g["home_team_score"], g["visitor_team_score"]
                nba_hist.setdefault(hid, []).append({"d": gd_s, "pf": hs, "pa": as_})
                nba_hist.setdefault(aid, []).append({"d": gd_s, "pf": as_, "pa": hs})
                mid = f"nba_{g['id']}"
                ex = db.query(MatchRecord).filter(MatchRecord.id == mid, MatchRecord.settled == False).first()
                if ex:
                    _apply_settlement(db, ex, hs, as_, float(hs), float(as_))
                    auto_settled += 1

        def _nba_prof(tid: int, gd: date, is_away: bool = False, at_altitude: Optional[str] = None):
            hl = sorted(nba_hist.get(tid, []), key=lambda x: x["d"], reverse=True)[:10]
            if not hl:
                return 115.0, 114.0, 99.5, 0.0, 0, "բազային միջին"
            raw_pf = sum(x["pf"] for x in hl) / len(hl)
            raw_pa = sum(x["pa"] for x in hl) / len(hl)
            reg_w = len(hl) / (len(hl) + 4.0)
            pf = reg_w * raw_pf + (1.0 - reg_w) * 114.0
            pa = reg_w * raw_pa + (1.0 - reg_w) * 114.0
            pace = max(95.5, min(104.5, 99.5 * ((pf + pa) / 228.0)))
            ortg, drtg = round(pf / (pace / 100.0), 1), round(pa / (pace / 100.0), 1)
            rd = (gd - date.fromisoformat(hl[0]["d"])).days
            games_last_3d = sum(1 for x in hl if 1 <= (gd - date.fromisoformat(x["d"])).days <= 3)
            is_b2b = rd <= 1
            is_3in4 = games_last_3d >= 2

            # Quant v23 Schedule & Altitude spots (translated to nba_b2b_penalty units of ~2.1 pts)
            rf = 0.0
            tags = []
            if is_b2b:
                rf += -1.10 if is_away else -0.67  # Away B2B ~-2.3 pts, Home B2B ~-1.4 pts
                tags.append("Արտագնա B2B" if is_away else "Տնային B2B")
            elif rd >= 3:
                rf += 0.45
                tags.append(f"{rd - 1} օր հանգիստ")
            else:
                tags.append("1 օր հանգիստ")
            if is_3in4:
                rf -= 0.52  # ~-1.1 pts for 3rd game in 4 nights
                tags.append("3-in-4 հոգնած.")
            if is_away and at_altitude:
                alt_pen = -0.85 if (is_b2b or is_3in4) else -0.57  # Denver/Utah altitude
                if at_altitude == "utah":
                    alt_pen *= 0.78
                rf += alt_pen
                tags.append(f"🏔️ Բարձր. ({at_altitude.title()})")
            return ortg, drtg, round(pace, 1), round(rf, 2), len(hl), f"{len(hl)} խաղ՝ {pf:.1f}/{pa:.1f} մվ ({', '.join(tags)})"

        tg_alerts_queue: List[Tuple[str, str]] = []
        for g in [x for x in nba_up if x.get("status") != "Final"][:20]:
            gd = date.fromisoformat((g.get("date") or today.isoformat())[:10])
            ht, at = g["home_team"], g["visitor_team"]
            h_full_low = (ht.get("full_name") or "").lower()
            alt_tag = "denver" if "nuggets" in h_full_low else ("utah" if "jazz" in h_full_low else None)
            ho, hd, hp, hr, hn, htxt = _nba_prof(ht["id"], gd, is_away=False, at_altitude=None)
            ao, ad, ap, ar, an, atxt = _nba_prof(at["id"], gd, is_away=True, at_altitude=alt_tag)
            ko = format_yerevan_time(g.get("datetime") or g.get("status", ""))
            players_payload = (
                [{"team": ht["full_name"], "side": "home", **x} for x in inj_by_team.get(ht["id"], [])[:6]]
                + [{"team": at["full_name"], "side": "away", **x} for x in inj_by_team.get(at["id"], [])[:6]]
            )
            inj_p = _nba_injury_profile(players_payload)
            # Apply calibrated EPM lineup point-spread adjustments (65% weight to avoid double-counting recent games)
            h_lineup_adj = round(-min(6.0, inj_p["home_impact"] * 0.65), 2)
            a_lineup_adj = round(-min(6.0, inj_p["away_impact"] * 0.65), 2)
            badge = f"🟢 Quant v23 NBA ({min(hn, an)}+ խաղ • EPM + 3-in-4 + Altitude)" if min(hn, an) >= 3 else "🟡 Սահմանափակ պատմություն"
            notes = [
                badge,
                f"{ht['full_name']} (Տ / Պ1)՝ {htxt} • ORtg {ho} / DRtg {hd}" + (f" • EPM կորուստ {h_lineup_adj:+.1f} մվ" if h_lineup_adj < -0.5 else ""),
                f"{at['full_name']} (Հ / Պ2)՝ {atxt} • ORtg {ao} / DRtg {ad}" + (f" • EPM կորուստ {a_lineup_adj:+.1f} մվ" if a_lineup_adj < -0.5 else ""),
            ]
            if inj_p["missing_stars"]:
                star_txt = ", ".join(f"{s['name']} ({s['status']}, {s['epm']} EPM)" for s in inj_p["missing_stars"][:4])
                notes.append(f"🏥 Աստղերի բացակայություն՝ {star_txt}")
                for st_obj in inj_p["missing_stars"]:
                    if st_obj["epm"] >= 4.2:
                        tg_alerts_queue.append((
                            f"nba_inj_{g['id']}_{_norm_player(st_obj['name'])}",
                            f"🏥 <b>NBA ԱՍՏՂԻ ԲԱՑԱԿԱՅՈՒԹՅՈՒՆ</b>\n🏀 {ht['full_name']} vs {at['full_name']}\n⚠️ <b>{st_obj['name']}</b> ({st_obj['team']}) — {st_obj['status']} (ազդեց. ~{st_obj['epm']} մվ)\n⏰ {ko}",
                        ))
            mid = f"nba_{g['id']}"
            ex = db.query(MatchRecord).filter(MatchRecord.id == mid).first()
            if ex and not ex.settled:
                ex.kickoff_time, ex.home_team, ex.away_team = ko, f"{ht['full_name']} (Տ)", f"{at['full_name']} (Հ)"
                ex.home_ortg, ex.home_drtg, ex.home_pace, ex.home_rest = ho, hd, hp, hr
                ex.away_ortg, ex.away_drtg, ex.away_pace, ex.away_rest = ao, ad, ap, ar
                ex.home_lineup, ex.away_lineup = h_lineup_adj, a_lineup_adj
                ex.league_label, ex.notes, ex.players = "NBA • Quant v23 (EPM + Schedule)", notes, players_payload
                nba_n += 1
            elif not ex:
                db.add(MatchRecord(
                    id=mid, external_id=mid, sport="nba", league="NBA",
                    league_label="NBA • Quant v23 (EPM + Schedule)", kickoff_time=ko,
                    home_team=f"{ht['full_name']} (Տ)", away_team=f"{at['full_name']} (Հ)",
                    home_ortg=ho, home_drtg=hd, home_pace=hp, home_rest=hr,
                    away_ortg=ao, away_drtg=ad, away_pace=ap, away_rest=ar,
                    home_lineup=h_lineup_adj, away_lineup=a_lineup_adj,
                    notes=notes, players=players_payload,
                ))
                nba_n += 1

        # --- 2. FOOTBALL SYNC (ESPN ALL-12 + ALL-LEAGUE REFEREE ACCUMULATOR + ELO + UNDERSTAT) ---
        st_ref_db = _load_sharp_state(db)
        espn_refs_store: Dict[str, Dict[str, Any]] = dict(st_ref_db.get("espn_ref_stats") or {})
        espn_refs_seen: set = set(st_ref_db.get("espn_ref_seen_ids") or [])
        espn_refs_dirty = False

        espn_standings_all: Dict[str, Dict[str, Any]] = {}
        espn_diags = []
        for meta, ok, diag, evs, st_map in espn_results:
            espn_diags.append(diag)
            if ok:
                espn_ok += 1
            espn_standings_all.update(st_map)
            for ev in evs:
                comp = (ev.get("competitions") or [{}])[0]
                if not (comp.get("status") or {}).get("type", {}).get("completed"):
                    continue
                # Cards v3: accumulate referee yellow+red card stats across ALL 12 leagues from ESPN completed games
                ev_id_str = str(ev.get("id") or "")
                details = comp.get("details") or []
                ev_cards_tot = sum(1 for d in details if d.get("yellowCard") or d.get("redCard"))
                if ev_id_str and ev_id_str not in espn_refs_seen:
                    off_name = None
                    for off in (comp.get("officials") or []):
                        rn = off.get("displayName") or off.get("fullName")
                        if rn:
                            off_name = rn
                            break
                    if off_name and details:
                        rk = _norm_ref(off_name)
                        if rk:
                            rec_r = espn_refs_store.setdefault(rk, {"name": off_name, "cards": 0.0, "n": 0.0, "lg_avg": meta["avg_cards"]})
                            rec_r["cards"] = float(rec_r.get("cards", 0.0)) + float(ev_cards_tot)
                            rec_r["n"] = float(rec_r.get("n", 0.0)) + 1.0
                            espn_refs_seen.add(ev_id_str)
                            espn_refs_dirty = True

                comps = comp.get("competitors") or []
                h = next((c for c in comps if c.get("homeAway") == "home"), None)
                a = next((c for c in comps if c.get("homeAway") == "away"), None)
                if not h or not a:
                    continue
                hg, ag = _safe_float(h.get("score")), _safe_float(a.get("score"))
                if hg is not None and ag is not None:
                    mid = f"espn_{ev.get('id')}"
                    ex = db.query(MatchRecord).filter(MatchRecord.id == mid, MatchRecord.settled == False).first()
                    if ex:
                        _apply_settlement(db, ex, int(hg), int(ag), hg, ag)
                        if details:
                            _auto_settle_bets_for_match(db, ex.id, int(hg), int(ag), cards_tot=float(ev_cards_tot))
                        auto_settled += 1

        # Merge persisted ESPN All-League referees into live FDATA_REF_STATS (Bayesian smoothed)
        for rk, rv in espn_refs_store.items():
            if rk not in FDATA_REF_STATS and float(rv.get("n", 0)) >= 2:
                lg_a = float(rv.get("lg_avg") or 4.30)
                sm_a = (float(rv["cards"]) + 10.0 * lg_a) / (float(rv["n"]) + 10.0)
                FDATA_REF_STATS[rk] = {
                    "name": rv["name"],
                    "matches": int(rv["n"]),
                    "avg_cards": round(float(rv["cards"]) / float(rv["n"]), 2),
                    "ref_index": round(max(0.82, min(1.24, sm_a / lg_a)), 3),
                }
        SYNC_META["fdata_referees"] = len(FDATA_REF_STATS)
        if espn_refs_dirty:
            _save_sharp_state(db, {
                "espn_ref_stats": espn_refs_store,
                "espn_ref_seen_ids": list(espn_refs_seen)[-1500:],
            })

        SYNC_META["espn_diag"] = espn_diags[0] if espn_diags else "—"

        for meta, ok, diag, evs, st_map in espn_results:
            avg_g, avg_c, avg_y = meta["avg_goals"], meta["avg_corners"], meta["avg_cards"]
            default_ha = meta["home_adv"]
            for ev in evs:
                comp = (ev.get("competitions") or [{}])[0]
                if (comp.get("status") or {}).get("type", {}).get("completed"):
                    continue
                comps = comp.get("competitors") or []
                h = next((c for c in comps if c.get("homeAway") == "home"), None)
                a = next((c for c in comps if c.get("homeAway") == "away"), None)
                if not h or not a:
                    continue
                h_name = h.get("team", {}).get("displayName", "Home")
                a_name = a.get("team", {}).get("displayName", "Away")
                hk, ak = norm_team(h_name), norm_team(a_name)
                h_form, a_form = h.get("form") or "", a.get("form") or ""

                def _fb_prof(tkey: str, form_str: str):
                    us = UNDERSTAT_STATS.get(tkey)
                    fd = FDATA_TEAM_STATS.get(tkey)
                    es = st_map.get(tkey) or espn_standings_all.get(tkey)
                    f_part = f" • Ձև՝ {form_str}" if form_str else ""
                    elo = fd["elo"] if fd else None
                    elo_txt = f"Elo {int(elo)} • " if elo else ""
                    if fd and us:
                        att = round(0.55 * fd["att"] + 0.45 * us["npxg"], 2)
                        dfn = round(0.55 * fd["dfn"] + 0.45 * us["npxga"], 2)
                        return att, dfn, elo, max(fd["n"], us["n"]), "apex", f"{elo_txt}NPxG {us['npxg']}/{us['npxga']} • PPDA {us['ppda']}{f_part}"
                    if fd:
                        return fd["att"], fd["dfn"], elo, fd["n"], "elo_adj", f"{elo_txt}{fd['n']} խաղ՝ գոլ {fd['gf_pg']}/{fd['ga_pg']} • SoT {fd['sot_pg']}{f_part}"
                    if us:
                        return us["npxg"], us["npxga"], None, us["n"], "understat", f"Understat NPxG {us['npxg']}/{us['npxga']} • PPDA {us['ppda']}{f_part}"
                    if es:
                        return es["att"], es["dfn"], None, es["n"], "espn", f"{es['n']} խաղ (ESPN)՝ գոլ {es['gf_pg']}/{es['ga_pg']}{f_part}"
                    return avg_g, avg_g, None, 0, "base", f"լիգայի միջին բազա{f_part}"

                ha, hd, h_elo, hn, hsrc, htxt = _fb_prof(hk, h_form)
                aa, ad, a_elo, an, asrc, atxt = _fb_prof(ak, a_form)

                hfd, afd = FDATA_TEAM_STATS.get(hk) or {}, FDATA_TEAM_STATS.get(ak) or {}
                lg_ha = hfd.get("league_home_adv") or afd.get("league_home_adv") or default_ha
                c_real = (hfd.get("cf_pg") is not None) and (afd.get("cf_pg") is not None)
                y_real = (hfd.get("yf_pg") is not None) and (afd.get("yf_pg") is not None)
                exp_ch = round(0.55 * (hfd.get("cf_pg") or avg_c * 0.54) + 0.45 * (afd.get("ca_pg") or avg_c * 0.54), 2)
                exp_ca = round(0.55 * (afd.get("cf_pg") or avg_c * 0.46) + 0.45 * (hfd.get("ca_pg") or avg_c * 0.46), 2)
                exp_yh = round(0.55 * (hfd.get("yf_pg") or avg_y * 0.48) + 0.45 * (afd.get("ya_pg") or avg_y * 0.48), 2)
                exp_ya = round(0.55 * (afd.get("yf_pg") or avg_y * 0.52) + 0.45 * (hfd.get("ya_pg") or avg_y * 0.52), 2)

                if h_elo and a_elo:
                    conf_tier = "Բարձր (Elo + Prior)"
                    badge = f"🟢 APEX v8 (Elo + Մրցակցով ճշգրտված • {min(hn, an)}+ խաղ)"
                elif min(hn, an) >= 3:
                    conf_tier = "Միջին"
                    badge = f"🟢 Իրական տվյալ ({min(hn, an)}+ խաղ • ESPN)"
                else:
                    conf_tier = "Զգույշ"
                    badge = "🟡 Սահմանափակ տվյալ (ESPN բազա)"

                # Extract referee from ESPN competition officials (if listed) + Derby check
                ref_raw = None
                for off in (comp.get("officials") or []):
                    rn = off.get("displayName") or off.get("fullName")
                    if rn:
                        ref_raw = rn
                        break
                ref_idx_val, ref_disp = _lookup_ref_index(ref_raw)
                is_derby_fb = _is_derby_match(h_name, a_name)

                extra_m = {
                    "exp_corners_h": exp_ch, "exp_corners_a": exp_ca, "corners_real": c_real,
                    "exp_cards_h": exp_yh, "exp_cards_a": exp_ya, "cards_real": y_real,
                    "elo_h": h_elo, "elo_a": a_elo, "league_home_adv": lg_ha,
                    "confidence_tier": conf_tier,
                    "is_derby": is_derby_fb,
                    "ref_name": ref_disp,
                    "ref_index": ref_idx_val,
                }

                ko = format_yerevan_time(ev.get("date", ""))
                odds_note = None
                odds_list = comp.get("odds") or []
                if odds_list and isinstance(odds_list[0], dict):
                    det, ou = odds_list[0].get("details"), odds_list[0].get("overUnder")
                    if det or ou:
                        odds_note = f"Շուկայի կողմնորոշիչ (ESPN)՝ {det or ''}{f' • O/U {ou}' if ou else ''}"

                notes = [badge, f"{h_name} (Տ)՝ {htxt}", f"{a_name} (Հ)՝ {atxt}"]
                if odds_note:
                    notes.append(odds_note)

                mid = f"espn_{ev.get('id')}"
                ex = db.query(MatchRecord).filter(MatchRecord.id == mid).first()
                if ex and not ex.settled:
                    ex.kickoff_time, ex.home_team, ex.away_team = ko, f"{h_name} (Տ)", f"{a_name} (Հ)"
                    ex.league, ex.league_label = meta["code"], meta["name"]
                    ex.league_avg_goals, ex.home_npxg, ex.home_xga, ex.away_npxg, ex.away_xga = avg_g, ha, hd, aa, ad
                    prev_sh = (ex.extra_metrics or {}).get("sharp")
                    if prev_sh:
                        extra_m = {**extra_m, "sharp": prev_sh}
                    ex.notes, ex.extra_metrics = notes, extra_m
                    fb_n += 1
                elif not ex:
                    db.add(MatchRecord(
                        id=mid, external_id=str(ev.get("id")), sport="football", league=meta["code"],
                        league_label=meta["name"], kickoff_time=ko,
                        home_team=f"{h_name} (Տ)", away_team=f"{a_name} (Հ)",
                        league_avg_goals=avg_g, home_npxg=ha, home_xga=hd, away_npxg=aa, away_xga=ad,
                        notes=notes, players=[], extra_metrics=extra_m,
                    ))
                    fb_n += 1

        db.flush()

        # Sync Sharp Odds (60% Pinnacle + 40% Betfair Exchange) — DB-persisted Credit Shield (v19)
        now_ts = time.time()
        up_all = db.query(MatchRecord).filter(MatchRecord.settled == False).all()
        if THE_ODDS_API_KEY:
            st_db = _load_sharp_state(db)
            last_ts = max(float(SYNC_META.get("sharp_last_ts") or 0.0), float(st_db.get("sharp_last_ts") or 0.0))
            if st_db.get("sharp_remaining") and SYNC_META.get("sharp_remaining") in ("—", "", None):
                SYNC_META["sharp_remaining"] = st_db["sharp_remaining"]
            if st_db.get("sharp_status") and SYNC_META.get("sharp_status") in ("անջատված", ""):
                SYNC_META["sharp_status"] = st_db["sharp_status"]
            rem_str = str(SYNC_META.get("sharp_remaining") or st_db.get("sharp_remaining") or "")
            rem_int = int(rem_str) if rem_str.isdigit() else None
            eff_cooldown, sh_mode, eco_mode = _sharp_interval_for_rem(rem_int)
            SYNC_META["sharp_eco"] = eco_mode
            SYNC_META["sharp_mode"] = sh_mode
            elapsed = now_ts - last_ts

            should_fetch = False
            if force_sharp:
                if elapsed >= SHARP_MANUAL_GUARD_SEC:
                    should_fetch = True
                else:
                    SYNC_META["sharp_last_info"] = f"պաշտպանված ({int(SHARP_MANUAL_GUARD_SEC - elapsed)}վ)"
            elif elapsed >= eff_cooldown:
                if rem_int is not None and rem_int <= 6:
                    SYNC_META["sharp_status"] = "պահուստ"
                    SYNC_META["sharp_last_info"] = "ավտո-դադար (≤6 կր.)"
                else:
                    should_fetch = True

            if should_fetch:
                now_yvn = datetime.now(YEREVAN_TZ)
                win_h = 60.0 if force_sharp else 36.0
                soon_lgs = set()
                for m in up_all:
                    if m.league not in ODDS_API_SPORT_MAP:
                        continue
                    hrs = _parse_kickoff_hours(m.kickoff_time, now_yvn)
                    if hrs is not None and -1.5 <= hrs <= win_h:
                        soon_lgs.add(m.league)
                act_lgs = sorted(soon_lgs)
                if not act_lgs and force_sharp:
                    act_lgs = sorted({m.league for m in up_all if m.league in ODDS_API_SPORT_MAP})
                # Claim timestamp BEFORE network call so Render restarts never double-charge
                _save_sharp_state(db, {"sharp_last_ts": now_ts})
                SYNC_META["sharp_last_ts"] = now_ts
                if act_lgs:
                    async with httpx.AsyncClient(headers=BROWSER_HEADERS, follow_redirects=True) as s_client:
                        sharp_map, s_status, s_rem = await _fetch_sharp_odds_for_leagues(s_client, act_lgs)
                else:
                    sharp_map, s_status, s_rem = {}, "OK", SYNC_META.get("sharp_remaining", "—")
                SYNC_META["sharp_status"] = s_status
                SYNC_META["sharp_remaining"] = s_rem
                SYNC_META["sharp_last_info"] = f"{len(act_lgs)} լիգա" if act_lgs else "թենիս ստուգում"
                for m in up_all:
                    if m.sport == "tennis":
                        continue
                    hk = norm_team(m.home_team.replace(" (Տ)", ""))
                    ak = norm_team(m.away_team.replace(" (Հ)", ""))
                    sh = sharp_map.get((hk, ak))
                    if not sh:
                        continue
                    em = dict(m.extra_metrics or {})
                    prev_sh = em.get("sharp") or {}
                    # Preserve opening prices only on the same market line
                    for ok_k, nk_k in [
                        ("open_1", "nv_1"), ("open_x", "nv_x"), ("open_2", "nv_2"),
                        ("open_o25", "nv_o25"), ("open_u25", "nv_u25"),
                    ]:
                        sh[ok_k] = prev_sh.get(ok_k) or sh.get(nk_k)

                    steams = []
                    steam_map = {}
                    sp_l = sh.get("sp_line")
                    prev_sp_l = prev_sh.get("open_sp_line")
                    if prev_sp_l is None:
                        prev_sp_l = prev_sh.get("sp_line")
                    sh["open_sp_line"] = prev_sp_l if prev_sp_l is not None else sp_l
                    if sp_l is not None and prev_sp_l is not None and abs(sp_l - prev_sp_l) < 0.01:
                        sh["open_sp_h"] = prev_sh.get("open_sp_h") or sh.get("nv_sp_h")
                        sh["open_sp_a"] = prev_sh.get("open_sp_a") or sh.get("nv_sp_a")
                    else:
                        sh["open_sp_h"] = sh.get("nv_sp_h")
                        sh["open_sp_a"] = sh.get("nv_sp_a")
                        shift_thr = 1.5 if m.sport == "nba" else 0.5
                        if sp_l is not None and prev_sp_l is not None and abs(sp_l - prev_sp_l) >= shift_thr:
                            if sp_l < prev_sp_l:
                                steams.append(f"🔥 STEAM Ֆորա Տ: {prev_sp_l:+g} → {sp_l:+g}")
                                steam_map["SP_H"] = {"open": prev_sp_l, "now": sp_l, "drop_pct": round(abs(sp_l - prev_sp_l), 1), "is_line": True}
                            else:
                                steams.append(f"🔥 STEAM Ֆորա Հ: {-prev_sp_l:+g} → {-sp_l:+g}")
                                steam_map["SP_A"] = {"open": -prev_sp_l, "now": -sp_l, "drop_pct": round(abs(sp_l - prev_sp_l), 1), "is_line": True}

                    tl = sh.get("tot_line")
                    prev_tl = prev_sh.get("open_tot_line")
                    if prev_tl is None:
                        prev_tl = prev_sh.get("tot_line")
                    sh["open_tot_line"] = prev_tl if prev_tl is not None else tl
                    if tl is not None and prev_tl is not None and abs(tl - prev_tl) < 0.01:
                        sh["open_o_tot"] = prev_sh.get("open_o_tot") or sh.get("nv_o_tot")
                        sh["open_u_tot"] = prev_sh.get("open_u_tot") or sh.get("nv_u_tot")
                    else:
                        sh["open_o_tot"] = sh.get("nv_o_tot")
                        sh["open_u_tot"] = sh.get("nv_u_tot")
                        tot_shift_thr = 2.0 if m.sport == "nba" else 0.5
                        if tl is not None and prev_tl is not None and abs(tl - prev_tl) >= tot_shift_thr:
                            if tl > prev_tl:
                                steams.append(f"🔥 STEAM Տոտալ Over: {prev_tl:g} → {tl:g}")
                                steam_map["TOT_O"] = {"open": prev_tl, "now": tl, "drop_pct": round(abs(tl - prev_tl), 1), "is_line": True}
                            else:
                                steams.append(f"🔥 STEAM Տոտալ Under: {prev_tl:g} → {tl:g}")
                                steam_map["TOT_U"] = {"open": prev_tl, "now": tl, "drop_pct": round(abs(tl - prev_tl), 1), "is_line": True}

                    sp_h_lbl = f"Ֆորա Տ ({sp_l:+g})" if sp_l is not None else "Ֆորա Տ"
                    sp_a_lbl = f"Ֆորա Հ ({-sp_l:+g})" if sp_l is not None else "Ֆորա Հ"
                    check_pairs = [
                        ("Տանտեր (1)", "1", "open_1", "nv_1"),
                        ("Ոչ-ոքի (X)", "X", "open_x", "nv_x"),
                        ("Հյուր (2)", "2", "open_2", "nv_2"),
                        (sp_h_lbl, "SP_H", "open_sp_h", "nv_sp_h"),
                        (sp_a_lbl, "SP_A", "open_sp_a", "nv_sp_a"),
                        ("Over 2.5", "O2.5", "open_o25", "nv_o25"),
                        ("Under 2.5", "U2.5", "open_u25", "nv_u25"),
                        (f"Over {tl:g}" if tl is not None else "Over", "TOT_O", "open_o_tot", "nv_o_tot"),
                        (f"Under {tl:g}" if tl is not None else "Under", "TOT_U", "open_u_tot", "nv_u_tot"),
                    ]
                    for lbl, code_k, ok_k, nk_k in check_pairs:
                        ov, nv = sh.get(ok_k), sh.get(nk_k)
                        if ov and nv and ov > 1.05 and code_k not in steam_map:
                            drop_pct = ((ov - nv) / ov) * 100.0
                            if drop_pct >= 3.5:
                                steams.append(f"🔥 STEAM {lbl}: {ov} → {nv} (-{drop_pct:.1f}%)")
                                steam_map[code_k] = {"open": ov, "now": nv, "drop_pct": round(drop_pct, 1)}
                    sh["prev_nv_map"] = {
                        "1": prev_sh.get("nv_1"), "X": prev_sh.get("nv_x"), "2": prev_sh.get("nv_2"),
                        "1X": prev_sh.get("nv_1x"), "X2": prev_sh.get("nv_x2"),
                        "O2.5": prev_sh.get("nv_o25"), "U2.5": prev_sh.get("nv_u25"),
                    }
                    sh["steams"] = steams
                    sh["steam_map"] = steam_map
                    sh["has_steam"] = bool(steams)
                    if steams:
                        tg_alerts_queue.append((
                            f"steam_{m.id}_{steams[0][:28]}",
                            f"🔥 <b>SHARP STEAM ԱԶԴԱՆՇԱՆ</b>\n⚽ {m.home_team} vs {m.away_team} ({m.league})\n{' | '.join(steams[:2])}\n⏰ {m.kickoff_time}",
                        ))
                    sh["updated"] = datetime.now(YEREVAN_TZ).strftime("%H:%M YVN")
                    em["sharp"] = sh
                    m.extra_metrics = em
                    if sh.get("nv_1"):
                        m.closing_1 = sh.get("nv_1")
                    if sh.get("nv_x"):
                        m.closing_x = sh.get("nv_x")
                    if sh.get("nv_2"):
                        m.closing_2 = sh.get("nv_2")
                # Also discover & fetch active ATP/WTA 500/1000/Grand Slam singles (0 cr discovery, 1 cr/tournament h2h)
                can_ten_odds = force_sharp or (not str(s_rem).isdigit()) or int(str(s_rem)) > 6
                async with httpx.AsyncClient(headers=BROWSER_HEADERS, follow_redirects=True) as t_client:
                    ten_evs, ten_cnt, ten_rem = await _fetch_active_tennis_odds(t_client, allow_odds=can_ten_odds)
                SYNC_META["tennis_active"] = ten_cnt
                if ten_cnt > 0 and act_lgs:
                    SYNC_META["sharp_last_info"] = f"{len(act_lgs)} լիգա • {ten_cnt} թենիս"
                elif ten_cnt > 0:
                    SYNC_META["sharp_last_info"] = f"{ten_cnt} թենիս"
                if ten_rem and str(ten_rem).isdigit():
                    s_rem = str(min(int(str(s_rem)), int(str(ten_rem)))) if str(s_rem).isdigit() else str(ten_rem)
                    SYNC_META["sharp_remaining"] = s_rem
                for te in ten_evs:
                    tmid = f"ten_{te['id']}"
                    ex_t = db.query(MatchRecord).filter(MatchRecord.id == tmid).first()
                    prev_sh = ((ex_t.extra_metrics or {}).get("sharp") or {}) if ex_t else {}
                    t_sh = {
                        "source": te["source"], "nv_1": te["nv_1"], "nv_2": te["nv_2"],
                        "open_1": prev_sh.get("open_1") or te["nv_1"],
                        "open_2": prev_sh.get("open_2") or te["nv_2"],
                        "updated": datetime.now(YEREVAN_TZ).strftime("%H:%M YVN"),
                    }
                    t_steams, t_smap = [], {}
                    for lbl, ck, ok_k, nk_k in [(te["p1"], "1", "open_1", "nv_1"), (te["p2"], "2", "open_2", "nv_2")]:
                        ov, nv = t_sh.get(ok_k), t_sh.get(nk_k)
                        if ov and nv and ov > 1.05:
                            dp = ((ov - nv) / ov) * 100.0
                            if dp >= 3.5:
                                t_steams.append(f"🔥 STEAM {lbl}: {ov} → {nv} (-{dp:.1f}%)")
                                t_smap[ck] = {"open": ov, "now": nv, "drop_pct": round(dp, 1)}
                    t_sh["steams"] = t_steams
                    t_sh["steam_map"] = t_smap
                    t_sh["has_steam"] = bool(t_steams)
                    t_ko = format_yerevan_time(te["commence_time"])
                    t_em = {"sharp": t_sh, "sport_key": te["sport_key"]}
                    t_notes = [f"🎾 {te['league_label']} • {te['source']}"]
                    if ex_t and not ex_t.settled:
                        ex_t.kickoff_time = t_ko
                        ex_t.league_label = te["league_label"]
                        ex_t.extra_metrics = t_em
                        ex_t.notes = t_notes
                    elif not ex_t:
                        db.add(MatchRecord(
                            id=tmid, external_id=te["id"], sport="tennis", league=te["tour"],
                            league_label=te["league_label"], kickoff_time=t_ko,
                            home_team=te["p1"], away_team=te["p2"],
                            notes=t_notes, players=[], extra_metrics=t_em,
                        ))
                db.flush()
                up_all = db.query(MatchRecord).filter(MatchRecord.settled == False).all()

                rem_after = int(str(s_rem)) if str(s_rem).isdigit() else rem_int
                _, sh_mode_after, eco_after = _sharp_interval_for_rem(rem_after)
                SYNC_META["sharp_eco"] = eco_after
                SYNC_META["sharp_mode"] = sh_mode_after
                _save_sharp_state(db, {
                    "sharp_last_ts": now_ts,
                    "sharp_remaining": s_rem,
                    "sharp_status": s_status,
                })

            # Always keep sharp_matched & sharp_steams synced from DB (even when fetch was skipped)
            SYNC_META["sharp_matched"] = sum(1 for m in up_all if (m.extra_metrics or {}).get("sharp"))
            SYNC_META["sharp_steams"] = sum(1 for m in up_all if ((m.extra_metrics or {}).get("sharp") or {}).get("has_steam"))

        # Auto-settle completed Tennis matches via free ESPN scoreboard (0 credits)
        open_tennis = db.query(MatchRecord).filter(MatchRecord.sport == "tennis", MatchRecord.settled == False).all()
        if open_tennis:
            need_tours = sorted({m.league.lower() for m in open_tennis if m.league in ("ATP", "WTA")})
            if need_tours:
                async with httpx.AsyncClient(headers=BROWSER_HEADERS, follow_redirects=True) as ts_client:
                    t_res = await _fetch_espn_tennis_results(ts_client, need_tours, today)
                if t_res:
                    auto_settled += _settle_tennis_matches_from_results(db, open_tennis, t_res)

        # Auto-place Quant v22 bets: Live (NBA / Cards / Totals / Tennis, max 15/day) + Shadow (Football 1X2/Spread)
        w_cur = w_dict(db.query(ModelWeights).filter(ModelWeights.id == 1).first())
        now_yvn_auto = datetime.now(YEREVAN_TZ)
        today_utc_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
        all_auto_existing = db.query(BetRecord).filter(BetRecord.is_auto == True).all()
        existing_auto: Dict[Tuple[str, str], BetRecord] = {
            (b.match_id, _slot_for_code(b.pick_code)): b
            for b in all_auto_existing
        }
        today_live_cnt = sum(
            1 for b in all_auto_existing
            if (b.mode or "live") == "live" and b.created_at and b.created_at >= today_utc_start
        )
        cb_active, cb_reason = _evaluate_circuit_breaker(db)
        SYNC_META["circuit_breaker"] = cb_active
        SYNC_META["circuit_breaker_reason"] = cb_reason
        if cb_active:
            tg_alerts_queue.append((
                f"cb_{today.isoformat()}",
                f"🛑 <b>CIRCUIT BREAKER ՄԻԱՑՎԱԾ Է</b>\n{cb_reason}\nՆոր ավտո-խաղադրույքները ժամանակավոր տեղափոխվել են Shadow ռեժիմ՝ բանկրոլը պաշտպանելու համար։",
            ))
        upcoming_rows = db.query(MatchRecord).filter(MatchRecord.settled == False).all()
        for m in upcoming_rows:
            sh_m = (m.extra_metrics or {}).get("sharp")
            hrs_to_ko = _parse_kickoff_hours(m.kickoff_time, now_yvn_auto)
            is_prematch = (hrs_to_ko is None) or (hrs_to_ko > 0.08)
            if not is_prematch:
                continue
            fair = calc_football(m, w_cur) if m.sport == "football" else (calc_tennis(m) if m.sport == "tennis" else calc_nba(m, w_cur))
            sel_by_slot = {s["slot"]: s for s in _select_best_auto_picks(m, fair, sh_m)}
            for slot in ("SIDE", "TOTAL", "SPECIAL"):
                ex_b = existing_auto.get((m.id, slot))
                sel = sel_by_slot.get(slot)
                if ex_b:
                    if ex_b.status == "open" and sh_m:
                        if (ex_b.source_tag or "MODEL") == "MODEL" and sel and sel.get("has_real_market"):
                            ex_b.market_label = sel["market_label"]
                            ex_b.pick_code = sel["pick_code"]
                            ex_b.fair_odd = sel["fair_odd"]
                            ex_b.book_odd = float(sel.get("book_odd") or sel["fair_odd"])
                            ex_b.ev_pct = float(sel.get("ev_pct") or 0.0)
                            ex_b.source_tag = sel["source_tag"]
                            new_mode = sel.get("mode", ex_b.mode or "shadow")
                            if new_mode == "live" and (cb_active or today_live_cnt >= MAX_DAILY_LIVE_BETS):
                                new_mode = "shadow"
                            if (ex_b.mode or "shadow") != "live" and new_mode == "live":
                                today_live_cnt += 1
                            ex_b.mode = new_mode
                        co = _sharp_odd_for_code(sh_m, ex_b.pick_code)
                        if co:
                            ex_b.closing_odd = co
                    continue
                if sel:
                    bet_mode = sel.get("mode", "shadow")
                    if bet_mode == "live" and (cb_active or today_live_cnt >= MAX_DAILY_LIVE_BETS):
                        bet_mode = "shadow"  # Circuit Breaker or daily 15 Live cap protection
                    co = _sharp_odd_for_code(sh_m, sel["pick_code"])
                    real_book_odd = float(sel.get("book_odd") or sel["fair_odd"])
                    real_ev_pct = float(sel.get("ev_pct") or 0.0)
                    nb = BetRecord(
                        match_id=m.id, sport=m.sport, league=m.league,
                        match_label=f"{m.home_team} vs {m.away_team}",
                        market_label=sel["market_label"], pick_code=sel["pick_code"],
                        fair_odd=sel["fair_odd"], book_odd=real_book_odd,
                        closing_odd=co, ev_pct=real_ev_pct, stake=100.0,
                        is_auto=True, source_tag=sel["source_tag"],
                        mode=bet_mode, kelly_pct=float(sel.get("kelly_pct") or 0.0),
                        model_version=CURRENT_MODEL_VERSION,
                    )
                    db.add(nb)
                    existing_auto[(m.id, slot)] = nb
                    if bet_mode == "live":
                        today_live_cnt += 1
                        f_odd = float(sel["fair_odd"])
                        t0 = round(max(1.50, f_odd * 0.985), 2)
                        t25 = round(max(1.50, f_odd * 1.015), 2)
                        tg_alerts_queue.append((
                            f"live_{m.id}_{slot}_{sel['pick_code']}",
                            f"🎯 <b>ՆՈՐ LIVE ԱԶԴԱՆՇԱՆ ({sel['source_tag']})</b>\n🏆 {m.league} • {m.home_team} vs {m.away_team}\n📌 <b>{sel['market_label']}</b>\n💰 Շուկա՝ <b>{real_book_odd}</b> (EV {real_ev_pct:+.1f}%) | Fair: <b>{f_odd}</b> | Աջարա ≥{t0}\n📊 Kelly: <b>{sel.get('kelly_pct', 0)}%</b> • ⏰ {m.kickoff_time}",
                        ))

        # Auto-settle any open Corner/Card bets when Football-Data CSVs arrive
        if curr_csvs:
            fdata_lookup: Dict[Tuple[str, str, str], Tuple[int, int, Optional[float], Optional[float]]] = {}
            for fd_k, rows in curr_csvs.items():
                lg_code = FDATA_LEAGUES.get(fd_k, {}).get("code", fd_k)
                for r in rows:
                    hg, ag = _safe_float(r.get("FTHG")), _safe_float(r.get("FTAG"))
                    if hg is None or ag is None:
                        continue
                    hc, ac = _safe_float(r.get("HC")), _safe_float(r.get("AC"))
                    hy, ay = _safe_float(r.get("HY")), _safe_float(r.get("AY"))
                    hr, ar = _safe_float(r.get("HR")) or 0.0, _safe_float(r.get("AR")) or 0.0
                    c_tot = (hc + ac) if (hc is not None and ac is not None) else None
                    y_tot = (hy + ay + hr + ar) if (hy is not None and ay is not None) else None
                    fdata_lookup[(lg_code, norm_team(r["HomeTeam"]), norm_team(r["AwayTeam"]))] = (int(hg), int(ag), c_tot, y_tot)
            # Settle BOTH unsettled MatchRecords (fixes Chelsea 22.12 zombie bug) AND open bets from Football-Data CSVs
            unsettled_fb_matches = db.query(MatchRecord).filter(MatchRecord.sport == "football", MatchRecord.settled == False).all()
            for m_rec in unsettled_fb_matches:
                if m_rec.league not in FDATA_DOMESTIC_LEAGUES:
                    continue
                hrs_chk = _parse_kickoff_hours(m_rec.kickoff_time, now_yvn_auto)
                if hrs_chk is not None and hrs_chk > -1.5:
                    continue  # Match hasn't finished yet
                hk = norm_team(m_rec.home_team.replace(" (Տ)", ""))
                ak = norm_team(m_rec.away_team.replace(" (Հ)", ""))
                hit = fdata_lookup.get((m_rec.league, hk, ak))
                if hit:
                    _apply_settlement(db, m_rec, hit[0], hit[1], float(hit[0]), float(hit[1]))
                    _auto_settle_bets_for_match(db, m_rec.id, hit[0], hit[1], corners_tot=hit[2], cards_tot=hit[3])
                    auto_settled += 1

            open_specials = db.query(BetRecord).filter(BetRecord.status == "open", BetRecord.sport == "football").all()
            for b in open_specials:
                m_rec = db.query(MatchRecord).filter(MatchRecord.id == b.match_id).first()
                if not m_rec or m_rec.league not in FDATA_DOMESTIC_LEAGUES:
                    continue
                hk = norm_team(m_rec.home_team.replace(" (Տ)", ""))
                ak = norm_team(m_rec.away_team.replace(" (Հ)", ""))
                hit = fdata_lookup.get((m_rec.league, hk, ak))
                if hit:
                    _auto_settle_bets_for_match(db, m_rec.id, hit[0], hit[1], corners_tot=hit[2], cards_tot=hit[3])

        # Zombie Match & Orphan Open Bet Sweeper (>30h past kickoff -> archive match; >48h -> void orphan bets)
        _sweep_zombie_matches(db)

        db.commit()
        if tg_alerts_queue and TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
            for dkey, msg in tg_alerts_queue[:10]:
                await _send_telegram(msg, dedup_key=dkey, db=db)
        SYNC_META["espn_ok"] = espn_ok
        SYNC_META["last_sync"] = datetime.now(YEREVAN_TZ).strftime("%d.%m • %H:%M YVN")
        SYNC_META["auto_settled"] += auto_settled
        invalidate_cache()
    finally:
        db.close()
    return f"Ֆուտբոլ (ESPN {espn_ok}/{len(ESPN_LEAGUES)}): {fb_n} • NBA: {nba_n} • Ավտո-ավարտված: {auto_settled}"


def _sweep_zombie_matches(db: Session) -> Tuple[int, int]:
    """Archives expired matches (>30h past kickoff) and voids orphan open bets (>48h past kickoff)."""
    now_yvn = datetime.now(YEREVAN_TZ)
    z_matches = z_bets = 0
    for m in db.query(MatchRecord).filter(MatchRecord.settled == False).all():
        hrs = _parse_kickoff_hours(m.kickoff_time, now_yvn)
        if hrs is not None and hrs < -ZOMBIE_MATCH_HOURS:
            m.settled = True
            z_matches += 1
    open_bets = db.query(BetRecord).filter(BetRecord.status == "open").all()
    if open_bets:
        m_ids = list({b.match_id for b in open_bets})
        m_map = {m.id: m for m in db.query(MatchRecord).filter(MatchRecord.id.in_(m_ids)).all()}
        for b in open_bets:
            m = m_map.get(b.match_id)
            if not m:
                if b.created_at and (datetime.utcnow() - b.created_at).total_seconds() > ZOMBIE_BET_VOID_HOURS * 3600:
                    b.status, b.profit = "void", 0.0
                    z_bets += 1
                continue
            hrs = _parse_kickoff_hours(m.kickoff_time, now_yvn)
            if m.settled and m.actual_home_score is not None and m.actual_away_score is not None:
                _auto_settle_bets_for_match(db, m.id, int(m.actual_home_score), int(m.actual_away_score))
                continue
            if hrs is not None and hrs < -ZOMBIE_BET_VOID_HOURS:
                b.status, b.profit = "void", 0.0
                z_bets += 1
    return z_matches, z_bets


async def capture_closing_lines_job() -> int:
    """
    Quant v22 Auto-CLV Worker (runs every 2 minutes).
    Zero API calls unless an open bet's match starts within the next 6 minutes and lacks closing_odd.
    """
    if not THE_ODDS_API_KEY:
        return 0
    db = SessionLocal()
    updated = 0
    try:
        now_yvn = datetime.now(YEREVAN_TZ)
        open_bets = db.query(BetRecord).filter(BetRecord.status == "open", BetRecord.closing_odd == None).all()
        if not open_bets:
            return 0
        m_ids = list({b.match_id for b in open_bets})
        m_map = {m.id: m for m in db.query(MatchRecord).filter(MatchRecord.id.in_(m_ids)).all()}
        due_bets = []
        due_leagues = set()
        for b in open_bets:
            m = m_map.get(b.match_id)
            if not m or m.league not in ODDS_API_SPORT_MAP:
                continue
            hrs = _parse_kickoff_hours(m.kickoff_time, now_yvn)
            if hrs is not None and -0.05 <= hrs <= 0.12:  # -3m to +7m around kickoff
                due_bets.append((b, m))
                due_leagues.add(m.league)
        if not due_bets:
            return 0
        async with httpx.AsyncClient(headers=BROWSER_HEADERS, follow_redirects=True) as client:
            sharp_map, _, s_rem = await _fetch_sharp_odds_for_leagues(client, sorted(due_leagues))
        if s_rem:
            SYNC_META["sharp_remaining"] = s_rem
        for b, m in due_bets:
            hk = norm_team(m.home_team.replace(" (Տ)", ""))
            ak = norm_team(m.away_team.replace(" (Հ)", ""))
            sh = sharp_map.get((hk, ak))
            co = _sharp_odd_for_code(sh, b.pick_code)
            if co and co > 1.01:
                b.closing_odd = co
                updated += 1
        if updated:
            db.commit()
    except Exception:
        pass
    finally:
        db.close()
    return updated


# =============================================================================
# 4. FASTAPI APP, BET TRACKER API & QUANT v22 TERMINAL UI
# =============================================================================
app = FastAPI(title="FairLine Pro v24.0 Real-Market Quant Engine", version="24.0.0")
scheduler = AsyncIOScheduler()


@app.on_event("startup")
async def startup():
    Base.metadata.create_all(bind=engine)
    for stmt in (
        "ALTER TABLE matches ADD COLUMN IF NOT EXISTS extra_metrics JSON",
        "ALTER TABLE backtest_runs ADD COLUMN IF NOT EXISTS market_breakdown JSON",
        "ALTER TABLE bet_records ADD COLUMN IF NOT EXISTS is_auto BOOLEAN DEFAULT FALSE",
        "ALTER TABLE bet_records ADD COLUMN IF NOT EXISTS source_tag VARCHAR(24)",
        "ALTER TABLE bet_records ADD COLUMN IF NOT EXISTS mode VARCHAR(16) DEFAULT 'live'",
        "ALTER TABLE bet_records ADD COLUMN IF NOT EXISTS kelly_pct DOUBLE PRECISION DEFAULT 0.0",
        "ALTER TABLE bet_records ADD COLUMN IF NOT EXISTS model_version VARCHAR(16)",
        "ALTER TABLE bet_records ADD COLUMN IF NOT EXISTS closing_odd DOUBLE PRECISION",
    ):
        try:
            with engine.begin() as conn:
                conn.execute(text(stmt))
        except Exception:
            pass
    needs_v24_bt = False
    db = SessionLocal()
    try:
        w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
        if not w:
            w = ModelWeights(id=1, version=24.0, nba_home_pts=TARGET_NBA_HOME_PTS)
            db.add(w)
        # Preserve all historical auto-bets; tag pre-v24 bets as 'v23' so V24 filter shows clean real-market metrics
        try:
            db.execute(text("UPDATE bet_records SET source_tag = CASE WHEN is_auto = TRUE THEN 'GOLDEN' ELSE 'MANUAL' END WHERE source_tag IS NULL"))
            db.execute(text("UPDATE bet_records SET model_version = 'v23' WHERE model_version IS NULL"))
        except Exception:
            pass

        st_db = _load_sharp_state(db)
        # One-time V24 repair: restore NBA Home from V21's drifted 1.38 pts to true +2.30 pts
        if not st_db.get("v24_nba_home_fixed"):
            if w and float(w.nba_home_pts or 0.0) < 1.90:
                w.nba_home_pts = TARGET_NBA_HOME_PTS
            _save_sharp_state(db, {"v24_nba_home_fixed": True})
        if not st_db.get("v24_bt_refreshed"):
            needs_v24_bt = True
            _save_sharp_state(db, {"v24_bt_refreshed": True})

        # Preload persisted ESPN all-league referees immediately on boot
        for rk, rv in (st_db.get("espn_ref_stats") or {}).items():
            if float(rv.get("n", 0)) >= 2:
                lg_a = float(rv.get("lg_avg") or 4.30)
                sm_a = (float(rv["cards"]) + 10.0 * lg_a) / (float(rv["n"]) + 10.0)
                FDATA_REF_STATS[rk] = {
                    "name": rv["name"], "matches": int(rv["n"]),
                    "avg_cards": round(float(rv["cards"]) / float(rv["n"]), 2),
                    "ref_index": round(max(0.82, min(1.24, sm_a / lg_a)), 3),
                }
        SYNC_META["fdata_referees"] = len(FDATA_REF_STATS)

        # Clean any existing zombie matches (>30h old) right on boot
        _sweep_zombie_matches(db)
        db.commit()

        latest_bt = db.query(BacktestRun).order_by(BacktestRun.id.desc()).first()
        if latest_bt and latest_bt.by_league:
            _refresh_league_edge_map(latest_bt.by_league)
        if THE_ODDS_API_KEY:
            if st_db.get("sharp_last_ts"):
                SYNC_META["sharp_last_ts"] = float(st_db["sharp_last_ts"])
            if st_db.get("sharp_remaining"):
                SYNC_META["sharp_remaining"] = st_db["sharp_remaining"]
            if st_db.get("sharp_status"):
                SYNC_META["sharp_status"] = st_db["sharp_status"]
            up_cnt = db.query(MatchRecord).filter(MatchRecord.settled == False).all()
            SYNC_META["sharp_matched"] = sum(1 for m in up_cnt if (m.extra_metrics or {}).get("sharp"))
            SYNC_META["sharp_steams"] = sum(1 for m in up_cnt if ((m.extra_metrics or {}).get("sharp") or {}).get("has_steam"))
            rs = str(SYNC_META.get("sharp_remaining") or "")
            _, _sm, _se = _sharp_interval_for_rem(int(rs) if rs.isdigit() else None); SYNC_META["sharp_mode"], SYNC_META["sharp_eco"] = _sm, _se
    finally:
        db.close()
    scheduler.add_job(sync_live_apis, "interval", minutes=15, id="auto_sync_15m", replace_existing=True)
    scheduler.add_job(capture_closing_lines_job, "interval", minutes=2, id="clv_capture_2m", replace_existing=True)
    scheduler.start()
    asyncio.create_task(sync_live_apis(run_backtest=needs_v24_bt))


class LoginReq(BaseModel):
    pin: str


class BetCreateReq(BaseModel):
    match_id: str
    sport: str
    league: str
    match_label: str
    market_label: str
    pick_code: str = "CUSTOM"
    fair_odd: float
    book_odd: float
    stake: float = 1.0


class BetSettleReq(BaseModel):
    status: str


@app.post("/api/auth")
def auth(req: LoginReq):
    if req.pin.strip() != ANALYST_PIN:
        raise HTTPException(status_code=401, detail="Սխալ PIN կոդ")
    return {"ok": True, "sync_meta": SYNC_META}


@app.get("/api/matches")
def matches(db: Session = Depends(get_db)):
    now = time.time()
    if CACHE["matches_payload"] and (now - CACHE["matches_ts"]) < 25.0:
        return CACHE["matches_payload"]
    w = w_dict(db.query(ModelWeights).filter(ModelWeights.id == 1).first())
    rows = db.query(MatchRecord).filter(MatchRecord.settled == False).order_by(MatchRecord.kickoff_time.asc()).all()
    auto_bet_rows = db.query(BetRecord.match_id, BetRecord.market_label, BetRecord.pick_code, BetRecord.source_tag).filter(BetRecord.is_auto == True).all()
    auto_bet_map: Dict[str, List[str]] = {}
    for mid, lbl, pcode, stag in auto_bet_rows:
        auto_bet_map.setdefault(mid, []).append(f"{lbl}")
    now_yvn_view = datetime.now(YEREVAN_TZ)
    out = []
    for m in rows:
        hrs_view = _parse_kickoff_hours(m.kickoff_time, now_yvn_view)
        if hrs_view is not None and hrs_view < -3.5:
            continue  # Never display expired/zombie matches on Matches tab
        fair = calc_football(m, w) if m.sport == "football" else (calc_tennis(m) if m.sport == "tennis" else calc_nba(m, w))
        sh = dict((m.extra_metrics or {}).get("sharp") or {}) or None
        if sh:
            # Map objective model probabilities (only used as tie-breaker when within Sharp sanity guard)
            sp_l = sh.get("sp_line")
            tl = sh.get("tot_line")
            sp_h_lbl = f"Ֆորա Տ ({sp_l:+g})" if sp_l is not None else "Ֆորա Տ"
            sp_a_lbl = f"Ֆորա Հ ({-sp_l:+g})" if sp_l is not None else "Ֆորա Հ"
            sp_h_code = f"SP_H_{sp_l:g}" if sp_l is not None else "SP_H"
            sp_a_code = f"SP_A_{-sp_l:g}" if sp_l is not None else "SP_A"
            tot_o_code = f"TOT_O_{tl:g}" if tl is not None else "TOT_O"
            tot_u_code = f"TOT_U_{tl:g}" if tl is not None else "TOT_U"
            s1_lbl = m.home_team if m.sport == "tennis" else "Տանտեր"
            s2_lbl = m.away_team if m.sport == "tennis" else "Հյուր"
            pts, _ = _build_sharp_targets(sh, fair, s1_lbl=f"{s1_lbl} (1)", s2_lbl=f"{s2_lbl} (2)")
            sh["promo_targets"] = pts[:4]
            sh["has_steam"] = bool(sh.get("steams"))

            sharp_ev = []
            src_short = sh.get("source") or "Sharp"
            ev_rows = [
                (f"⚡ {s1_lbl} (1) • {src_short}", "1", sh.get("nv_1")),
                (f"⚡ {s2_lbl} (2) • {src_short}", "2", sh.get("nv_2")),
                (f"⚡ {sp_h_lbl} • {src_short}", sp_h_code, sh.get("nv_sp_h")),
                (f"⚡ {sp_a_lbl} • {src_short}", sp_a_code, sh.get("nv_sp_a")),
                (f"⚡ 1X • {src_short}", "1X", sh.get("nv_1x")),
                (f"⚡ X2 • {src_short}", "X2", sh.get("nv_x2")),
                (f"⚡ Over 2.5 • {src_short}", "O2.5", sh.get("nv_o25")),
                (f"⚡ Under 2.5 • {src_short}", "U2.5", sh.get("nv_u25")),
            ]
            if tl is not None and (abs(float(tl) - 2.5) >= 0.01 or not sh.get("nv_o25")):
                ev_rows.append((f"⚡ Over {tl:g} • {src_short}", tot_o_code, sh.get("nv_o_tot")))
                ev_rows.append((f"⚡ Under {tl:g} • {src_short}", tot_u_code, sh.get("nv_u_tot")))
            for lbl, ck, nv in ev_rows:
                if nv and nv > 1.02:
                    sharp_ev.append({"label": lbl, "code": ck, "fair_odd": nv, "prob": round(1.0 / nv, 4), "is_sharp": True})
            if sharp_ev:
                non_conflict = [mk for mk in (fair.get("ev_markets") or []) if str(mk.get("code") or "").startswith(("COR_", "CRN_", "CRD_"))]
                fair["ev_markets"] = sharp_ev + non_conflict
                v_cur = fair.get("verdict") or {}
                v_code = str(v_cur.get("code") or "")
                if not v_code.startswith(("COR_", "CRN_", "CRD_")) and pts:
                    top_t = pts[0]
                    why = []
                    if top_t.get("is_steam"):
                        if top_t.get("is_line_steam"):
                            why.append(f"🔥 Steam գծի տեղաշարժ ({top_t['open']} → {top_t['now_ref']})")
                        else:
                            why.append(f"🔥 Steam ({top_t['open']} → {top_t['nv']}, -{top_t['drop_pct']}%)")
                    if top_t.get("model_ok"):
                        why.append("✓ օբյեկտիվ մոդելը հաստատում է")
                    if not why:
                        why.append(f"օպտիմալ գործակից {sh.get('source', 'Sharp')} գծով")
                    fair["verdict"] = {
                        "pick": f"{'🔥 ' if top_t.get('is_steam') else '★ '}{top_t['label']} ({sh.get('source', 'Sharp')})",
                        "code": top_t["code"],
                        "fair_odd": top_t["nv"],
                        "prob_pct": round(100.0 / top_t["nv"], 1),
                        "is_golden": False,
                        "is_steam_pick": bool(top_t.get("is_steam")),
                        "reason": f"Առաջնային ընտրություն՝ {', '.join(why)}։",
                        "value_rule": f"Աջարաբեթում դիր՝ Ակցիա (-1.5%) ≥ {top_t['t0']} • Պլյուս (+1.5%) ≥ {top_t['t25']}։",
                    }
        out.append({
            "id": m.id, "sport": m.sport, "league": m.league, "league_label": m.league_label,
            "kickoff_time": m.kickoff_time, "home_team": m.home_team, "away_team": m.away_team,
            "has_auto_bet": m.id in auto_bet_map,
            "auto_bet_picks": auto_bet_map.get(m.id) or [],
            "auto_bet_pick": " • ".join(auto_bet_map.get(m.id) or []),
            "stake_amd": _amd_stake_for_league(m.league),
            "notes": m.notes or [], "players": m.players or [], "sharp": sh, "fair": fair,
        })
    payload = {"matches": out, "weights": w, "sync_meta": SYNC_META}
    CACHE["matches_payload"] = payload
    CACHE["matches_ts"] = now
    return payload


def _calc_bet_stats(items: List[BetRecord]) -> Dict[str, Any]:
    settled = [b for b in items if b.status in ("won", "lost")]
    staked = sum(b.stake for b in settled)
    profit = sum(b.profit for b in settled)
    wins = sum(1 for b in settled if b.status == "won")
    p_adj = sum(_sim_profit_at_mult(b, 0.975) for b in settled)
    p_thr = sum(_sim_profit_at_mult(b, 0.985) for b in settled)
    clvs = [((b.book_odd / b.closing_odd) - 1.0) * 100.0 for b in settled if b.closing_odd and b.closing_odd > 1.01]

    amd_staked = sum(_amd_stake_for_league(b.league) for b in settled)
    amd_profit = sum((float(b.profit) / max(1.0, float(b.stake))) * _amd_stake_for_league(b.league) for b in settled)
    amd_adj = sum((_sim_profit_at_mult(b, 0.975) / max(1.0, float(b.stake))) * _amd_stake_for_league(b.league) for b in settled)
    amd_thr = sum((_sim_profit_at_mult(b, 0.985) / max(1.0, float(b.stake))) * _amd_stake_for_league(b.league) for b in settled)
    active_items = [b for b in items if b.status != "void"]
    days = {b.created_at.strftime("%Y-%m-%d") for b in active_items if getattr(b, "created_at", None)}
    n_days = max(1, len(days))
    total_amd_turn = sum(_amd_stake_for_league(b.league) for b in active_items)
    return {
        "total": len(items), "open": sum(1 for b in items if b.status == "open"),
        "settled": len(settled), "wins": wins,
        "win_rate": round((wins / len(settled)) * 100.0, 1) if settled else 0.0,
        "profit": round(profit, 2), "staked": round(staked, 2),
        "roi_pct": round((profit / staked) * 100.0, 1) if staked > 0 else 0.0,
        "adj_profit": round(p_adj, 2),
        "adj_roi_pct": round((p_adj / staked) * 100.0, 1) if staked > 0 else 0.0,
        "thr_profit": round(p_thr, 2),
        "thr_roi_pct": round((p_thr / staked) * 100.0, 1) if staked > 0 else 0.0,
        "avg_clv": round(sum(clvs) / len(clvs), 2) if clvs else None,
        "clv_n": len(clvs),
        "avg_ev": round(sum(b.ev_pct for b in items) / len(items), 1) if items else 0.0,
        "amd_staked": int(round(amd_staked)),
        "amd_profit": int(round(amd_profit)),
        "amd_adj_profit": int(round(amd_adj)),
        "amd_thr_profit": int(round(amd_thr)),
        "days": len(days),
        "daily_avg_bets": round(len(active_items) / n_days, 1) if active_items else 0.0,
        "daily_avg_amd": int(round(total_amd_turn / n_days)) if active_items else 0,
    }


def _group_bet_stats(items: List[BetRecord], key_fn) -> List[Dict[str, Any]]:
    buckets: Dict[str, List[BetRecord]] = {}
    for b in items:
        k = key_fn(b)
        buckets.setdefault(k, []).append(b)
    out = [{"name": k, **_calc_bet_stats(v)} for k, v in buckets.items()]
    out.sort(key=lambda x: (-x["settled"], -x["total"], x["name"]))
    return out


SRC_LABELS = {"GOLDEN": "🏆 Ոսկե", "SHARP_STEAM": "🔥 Steam", "SHARP": "⚡ Sharp", "MODEL": "🧮 Մոդել"}


@app.get("/api/bets")
def list_bets(scope: str = "all", db: Session = Depends(get_db)):
    all_rows = db.query(BetRecord).order_by(BetRecord.id.desc()).all()
    v24_cnt = sum(1 for b in all_rows if (b.model_version or "v23") == CURRENT_MODEL_VERSION)
    rows = [b for b in all_rows if (b.model_version or "v23") == CURRENT_MODEL_VERSION] if scope == "v24" else all_rows
    auto_rows = [b for b in rows if b.is_auto]
    live_rows = [b for b in auto_rows if (b.mode or "live") == "live"]
    shadow_rows = [b for b in auto_rows if (b.mode or "live") == "shadow"]
    golden_rows = [b for b in live_rows if (b.source_tag or "MODEL") == "GOLDEN"]
    sharp_rows = [b for b in live_rows if (b.source_tag or "") in ("SHARP", "SHARP_STEAM")]
    model_rows = [b for b in live_rows if (b.source_tag or "MODEL") == "MODEL"]
    manual_rows = [b for b in rows if not b.is_auto]
    fb_live = [b for b in live_rows if b.sport == "football"]
    nba_live = [b for b in live_rows if b.sport == "nba"]
    ten_live = [b for b in live_rows if b.sport == "tennis"]
    return {
        "summary": _calc_bet_stats(rows),
        "auto_summary": _calc_bet_stats(live_rows),
        "shadow_summary": _calc_bet_stats(shadow_rows),
        "golden_summary": _calc_bet_stats(golden_rows),
        "sharp_summary": _calc_bet_stats(sharp_rows),
        "model_summary": _calc_bet_stats(model_rows),
        "manual_summary": _calc_bet_stats(manual_rows),
        "football_summary": _calc_bet_stats(fb_live),
        "nba_summary": _calc_bet_stats(nba_live),
        "tennis_summary": _calc_bet_stats(ten_live),
        "by_market": _group_bet_stats(live_rows, lambda b: _market_group_label(b.pick_code)),
        "by_source": _group_bet_stats(live_rows, lambda b: SRC_LABELS.get(b.source_tag or "MODEL", b.source_tag or "Մոդել")),
        "by_league": _group_bet_stats(live_rows, lambda b: b.league),
        "scope": scope,
        "v24_count": v24_cnt,
        "all_count": len(all_rows),
        "total_stored": len(rows),
        "bets": [{
            "id": b.id, "match_id": b.match_id, "sport": b.sport, "league": b.league,
            "match_label": b.match_label, "market_label": b.market_label, "pick_code": b.pick_code,
            "source_tag": b.source_tag or ("GOLDEN" if b.is_auto else "MANUAL"),
            "mode": b.mode or "live",
            "model_version": b.model_version or "v23",
            "kelly_pct": b.kelly_pct or 0.0,
            "fair_odd": b.fair_odd, "book_odd": b.book_odd, "closing_odd": b.closing_odd,
            "clv_pct": round(((b.book_odd / b.closing_odd) - 1.0) * 100.0, 2) if (b.closing_odd and b.closing_odd > 1.01) else None,
            "ev_pct": b.ev_pct, "stake": b.stake, "status": b.status, "profit": b.profit,
            "is_auto": bool(b.is_auto),
            "date": b.created_at.strftime("%d.%m %H:%M") if b.created_at else "",
        } for b in rows[:200]],
    }


@app.get("/api/bets/export.csv")
def export_bets_csv(db: Session = Depends(get_db)):
    rows = db.query(BetRecord).order_by(BetRecord.id.asc()).all()
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["id", "date", "sport", "league", "slot", "match", "market_group", "market", "pick_code", "source_tag", "is_auto", "fair_odd", "book_odd", "closing_odd", "clv_pct", "stake_usd", "stake_amd", "status", "profit_novig", "profit_adj_minus2_5", "profit_thr_minus1_5", "profit_amd_novig", "profit_amd_adj_minus2_5", "profit_amd_thr_minus1_5"])
    for b in rows:
        clv = round(((b.book_odd / b.closing_odd) - 1.0) * 100.0, 2) if (b.closing_odd and b.closing_odd > 1.01) else ""
        sa = _amd_stake_for_league(b.league) if b.is_auto else ""
        pa = int(round((float(b.profit) / max(1.0, float(b.stake))) * sa)) if b.is_auto else ""
        pa_adj = int(round((_sim_profit_at_mult(b, 0.975) / max(1.0, float(b.stake))) * sa)) if b.is_auto else ""
        pa_thr = int(round((_sim_profit_at_mult(b, 0.985) / max(1.0, float(b.stake))) * sa)) if b.is_auto else ""
        w.writerow([
            b.id, b.created_at.strftime("%Y-%m-%d %H:%M") if b.created_at else "",
            b.sport, b.league, _slot_for_code(b.pick_code), b.match_label, _market_group_label(b.pick_code), b.market_label,
            b.pick_code, b.source_tag or "", int(bool(b.is_auto)),
            b.fair_odd, b.book_odd, b.closing_odd or "", clv, b.stake, sa, b.status,
            b.profit, _sim_profit_at_mult(b, 0.975) if b.is_auto else "", _sim_profit_at_mult(b, 0.985) if b.is_auto else "",
            pa, pa_adj, pa_thr,
        ])
    data = buf.getvalue().encode("utf-8-sig")
    return Response(content=data, media_type="text/csv; charset=utf-8", headers={"Content-Disposition": 'attachment; filename="fairline_bets.csv"'})


@app.post("/api/bets")
def create_bet(req: BetCreateReq, db: Session = Depends(get_db)):
    if req.book_odd <= 1.01 or req.stake <= 0:
        raise HTTPException(status_code=400, detail="Սխալ գործակից կամ գումար")
    ev_pct = round(((1.0 / max(1.01, req.fair_odd)) * req.book_odd - 1.0) * 100.0, 1)
    b = BetRecord(
        match_id=req.match_id, sport=req.sport, league=req.league,
        match_label=req.match_label, market_label=req.market_label, source_tag="MANUAL",
        pick_code=req.pick_code, fair_odd=round(req.fair_odd, 2),
        book_odd=round(req.book_odd, 2), ev_pct=ev_pct, stake=round(req.stake, 2),
        model_version=CURRENT_MODEL_VERSION,
    )
    db.add(b)
    db.commit()
    return {"ok": True, "id": b.id, "ev_pct": ev_pct}


@app.post("/api/bets/reset-auto")
async def reset_auto_bets(db: Session = Depends(get_db)):
    db.query(BetRecord).filter(BetRecord.is_auto == True).delete(synchronize_session=False)
    db.commit()
    await sync_live_apis()
    return {"ok": True}


@app.post("/api/bets/{bet_id}/settle")
def settle_bet(bet_id: int, req: BetSettleReq, db: Session = Depends(get_db)):
    b = db.query(BetRecord).filter(BetRecord.id == bet_id).first()
    if not b:
        raise HTTPException(status_code=404, detail="Չի գտնվել")
    if req.status == "won":
        b.status, b.profit = "won", round(b.stake * (b.book_odd - 1.0), 2)
    elif req.status == "lost":
        b.status, b.profit = "lost", round(-b.stake, 2)
    else:
        b.status, b.profit = "void", 0.0
    db.commit()
    return {"ok": True}


@app.get("/api/audit")
def audit(db: Session = Depends(get_db)):
    logs = db.query(CalibrationLog).order_by(CalibrationLog.id.desc()).limit(50).all()
    w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
    bt = db.query(BacktestRun).order_by(BacktestRun.id.desc()).first()

    def _agg(items):
        n = len(items)
        rps = sum(x.rps_score for x in items) / n
        return {"count": n, "avg_rps": round(rps, 4), "avg_brier": round(sum(x.brier_score for x in items) / n, 4), "status": "Ուժեղ (<0.198)" if rps <= 0.198 else "Կայուն"}

    by_lg = {}
    for l in logs:
        by_lg.setdefault(l.league, []).append(l)
    bt_data = None
    if bt:
        bt_data = {
            "season": bt.season_label, "total_matches": bt.total_matches,
            "model_rps": bt.model_rps, "pinnacle_rps": bt.pinnacle_rps,
            "avg_clv_pct": bt.avg_clv_pct, "ev_bets": bt.ev_bets,
            "ev_roi_pct": bt.ev_roi_pct, "by_league": bt.by_league or [],
            "market_breakdown": bt.market_breakdown or {},
        }
    # Calibration Reliability Check across settled bets (Predicted implied % vs Actual win %)
    settled_bets = db.query(BetRecord).filter(BetRecord.status.in_(["won", "lost"])).all()
    cal_buckets = []
    for lo_p, hi_p, lbl in [(0.40, 0.50, "40–50%"), (0.50, 0.58, "50–58%"), (0.58, 0.66, "58–66%"), (0.66, 0.95, "66%+")]:
        grp = [b for b in settled_bets if b.fair_odd and lo_p <= (1.0 / max(1.01, b.fair_odd)) < hi_p]
        if grp:
            pred_avg = sum(1.0 / max(1.01, b.fair_odd) for b in grp) / len(grp)
            act_avg = sum(1.0 for b in grp if b.status == "won") / len(grp)
            cal_buckets.append({
                "bucket": lbl, "n": len(grp),
                "pred_pct": round(pred_avg * 100.0, 1),
                "actual_pct": round(act_avg * 100.0, 1),
                "diff_pct": round((act_avg - pred_avg) * 100.0, 1),
            })

    live_settled = [b for b in settled_bets if b.is_auto and (b.mode or "live") == "live"]
    clv_list = [((b.book_odd / b.closing_odd) - 1.0) * 100.0 for b in live_settled if b.closing_odd and b.closing_odd > 1.01]
    clv_sig = _clv_significance(clv_list)
    dd_mc = _drawdown_and_monte_carlo(live_settled)
    cb_active, cb_reason = _evaluate_circuit_breaker(db)
    SYNC_META["circuit_breaker"] = cb_active
    SYNC_META["circuit_breaker_reason"] = cb_reason

    return {
        "weights": w_dict(w), "sync_meta": SYNC_META, "backtest": bt_data,
        "quant_v22": {
            "overfit_guard": not AUTO_ADJUST_PARAMS_PER_MATCH,
            "devig_method": "Power Method",
            "cards_dist": f"NegBin v3 (1.83 գիծ + 12-Լիգա Մրցավար + Դերբի)",
            "real_market_only": True,
            "temp_scales": f"FB {TEMP_SCALE_FOOTBALL} / NBA {TEMP_SCALE_NBA}",
            "max_daily_live": MAX_DAILY_LIVE_BETS,
            "calibration": cal_buckets,
            "clv_sig": clv_sig,
            "risk_mc": dd_mc,
            "circuit_breaker": cb_active,
            "circuit_breaker_reason": cb_reason,
            "tg_enabled": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
            "referees_loaded": len(FDATA_REF_STATS),
            "line_shop_books": SYNC_META.get("line_shop_books", 10),
        },
        "audit": {"overall": _agg(logs) if logs else None, "by_league": [{"league": k, **_agg(v)} for k, v in sorted(by_lg.items())]},
        "logs": [{"match_label": l.match_label, "pred_summary": l.pred_summary, "actual_summary": l.actual_summary, "rps_score": l.rps_score, "brier_score": l.brier_score, "verdict_text": l.verdict_text, "adjustments": l.adjustments} for l in logs],
    }


@app.post("/api/telegram/test")
async def telegram_test():
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        raise HTTPException(
            status_code=400,
            detail="Render-ի Environment Variables-ում ավելացրու TELEGRAM_BOT_TOKEN և TELEGRAM_CHAT_ID բանալիները։",
        )
    ok = await _send_telegram(
        "✅ <b>FairLine Pro v23</b> Telegram բոտը հաջողությամբ միացված է։\nԱյսուհետ ակնթարթային կստանաս Live, 🔥 Steam և 🏥 NBA աստղերի ծանուցումները։"
    )
    if not ok:
        raise HTTPException(status_code=502, detail="Չհաջողվեց ուղարկել. ստուգիր TELEGRAM_BOT_TOKEN-ը և TELEGRAM_CHAT_ID-ն (և համոզվիր, որ բոտին /start ես սեղմել)։")
    return {"ok": True, "detail": "Թեստային հաղորդագրությունն ուղարկվեց քո Telegram-ին։"}


@app.post("/api/circuit-breaker/reset")
def reset_circuit_breaker(db: Session = Depends(get_db)):
    _save_sharp_state(db, {"cb_manual_override_until": time.time() + 7 * 86400})
    SYNC_META["circuit_breaker"] = False
    SYNC_META["circuit_breaker_reason"] = ""
    return {"ok": True}


@app.post("/api/backtest-now")
async def backtest_now():
    return {"ok": True, "summary": await sync_live_apis(run_backtest=True)}


@app.post("/api/sync-sharp")
async def sync_sharp_now():
    if not THE_ODDS_API_KEY:
        raise HTTPException(status_code=400, detail="THE_ODDS_API_KEY-ը դեռ ավելացված չէ Render-ում")
    elapsed = time.time() - float(SYNC_META.get("sharp_last_ts") or 0.0)
    if elapsed < SHARP_MANUAL_GUARD_SEC:
        wait_s = max(1, int(SHARP_MANUAL_GUARD_SEC - elapsed))
        return {"ok": True, "skipped": True, "detail": f"Sharp-ը թարմ է — սպասիր {wait_s} վայրկյան (կրեդիտները պաշտպանված են)։", "sync_meta": SYNC_META}
    summary = await sync_live_apis(force_sharp=True)
    return {"ok": True, "skipped": False, "summary": summary, "sync_meta": SYNC_META}


EMBEDDED_HTML = """<!DOCTYPE html>
<html lang="hy" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>FairLine Pro v24.0 — Real-Market Quant Engine</title>
  <script src="https://cdn.tailwindcss.com/3.4.17"></script>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&display=swap" rel="stylesheet" />
  <style>
    body { background: radial-gradient(circle at 20% 0%, #0d182d 0%, #050811 55%); color: #e5e7eb; font-family: 'Inter', system-ui, sans-serif; }
    .tabular-nums { font-variant-numeric: tabular-nums; }
    .glass { background: linear-gradient(180deg, rgba(19,28,46,0.94) 0%, rgba(11,17,30,0.96) 100%); border: 1px solid rgba(56,189,248,0.14); box-shadow: 0 10px 30px rgba(0,0,0,0.35); }
    .verdict-box { background: linear-gradient(135deg, rgba(16,185,129,0.14) 0%, rgba(6,182,212,0.10) 100%); border: 1px solid rgba(16,185,129,0.40); }
    .ev-bar { background: linear-gradient(135deg, rgba(15,23,42,0.95) 0%, rgba(17,24,39,0.95) 100%); border: 1px solid rgba(56,189,248,0.22); }
    .pill-active { background: linear-gradient(135deg, #06b6d4 0%, #10b981 100%); color: #020617; font-weight: 800; }
    .steam-card { border: 1.5px solid rgba(251,146,60,0.75) !important; box-shadow: 0 0 24px rgba(249,115,22,0.18); }
  </style>
</head>
<body class="min-h-screen antialiased pb-10">
  <div id="login-screen" class="min-h-screen flex items-center justify-center p-4">
    <div class="glass w-full max-w-sm rounded-3xl p-6 space-y-5">
      <div>
        <span class="px-2.5 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 border border-emerald-500/30 text-[10px] font-bold tracking-wide">v24.0 • REAL-MARKET QUANT • TOP-DOWN SHARP</span>
        <h1 class="text-2xl font-black text-white mt-2 tracking-tight">FairLine Pro</h1>
        <p class="text-xs text-slate-400 mt-1">Elo + 2-Սեզոն Prior • Opponent-Adjusted xG • Multi-Market Backtest</p>
      </div>
      <form id="pin-form" class="space-y-3">
        <input id="pin-input" type="password" inputmode="numeric" placeholder="Մուտքի PIN կոդ" required
          class="w-full px-4 py-3 rounded-xl bg-slate-950/80 border border-slate-700 text-sm text-white focus:outline-none focus:border-cyan-400" />
        <div id="pin-err" class="hidden text-xs text-rose-400"></div>
        <button type="submit" class="w-full py-3 rounded-xl pill-active text-sm shadow-lg shadow-cyan-500/20">Մուտք տերմինալ</button>
      </form>
    </div>
  </div>

  <div id="main-app" class="hidden max-w-5xl mx-auto p-3.5 sm:p-6 space-y-4">
    <header class="glass rounded-2xl p-3.5 sm:p-4 space-y-3">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div>
          <div class="flex items-center gap-2">
            <h1 class="text-lg sm:text-xl font-black text-white tracking-tight">FairLine Pro <span class="text-cyan-400">v24</span></h1>
            <span class="px-2 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 text-[10px] font-bold flex items-center gap-1">
              <span class="w-1.5 h-1.5 rounded-full bg-emerald-400 animate-pulse"></span> LIVE 3ր
            </span>
          </div>
          <p id="sync-status" class="text-[11px] text-slate-400 mt-0.5 tabular-nums"></p>
        </div>
        <div class="flex flex-wrap gap-1.5">
          <button onclick="switchMain('matches')" id="nav-matches" class="px-3 py-1.5 rounded-xl pill-active text-xs">Խաղեր</button>
          <button onclick="switchMain('bets')" id="nav-bets" class="px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-semibold">Մատյան</button>
          <button onclick="switchMain('backtest')" id="nav-backtest" class="px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-semibold">Backtest</button>
          <button onclick="switchMain('audit')" id="nav-audit" class="px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-semibold">Աուդիտ</button>
          <button onclick="syncSharpNow()" id="btn-sharp" class="px-2.5 py-1.5 rounded-xl bg-amber-500/15 text-amber-300 border border-amber-500/30 text-xs font-bold">⚡ Sharp</button>
          <button onclick="testTelegram()" id="btn-tg" class="px-2.5 py-1.5 rounded-xl bg-sky-500/15 text-sky-300 border border-sky-500/30 text-xs font-bold">✈️ TG</button>
        </div>
      </div>

      <div id="kpi-strip" class="grid grid-cols-5 gap-1.5 text-center tabular-nums text-[11px]">
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[9px]">Ֆուտբոլ</div><div id="kpi-fb" class="text-sm font-extrabold text-cyan-300">0</div></div>
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[9px]">NBA</div><div id="kpi-nba" class="text-sm font-extrabold text-amber-300">0</div></div>
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[9px]">Թենիս</div><div id="kpi-ten" class="text-sm font-extrabold text-lime-300">0</div></div>
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[9px]">Բաց</div><div id="kpi-open" class="text-sm font-extrabold text-white">0</div></div>
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[9px]">ROI</div><div id="kpi-roi" class="text-sm font-extrabold text-emerald-300">0%</div></div>
      </div>
    </header>

    <div id="filter-bar" class="space-y-2">
      <div class="flex flex-wrap items-center gap-1.5">
        <button data-sport="all" class="sport-btn px-3 py-1.5 rounded-xl pill-active text-xs">Բոլորը</button>
        <button data-sport="football" class="sport-btn px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-medium">Ֆուտբոլ</button>
        <button data-sport="nba" class="sport-btn px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-medium">NBA</button>
        <button data-sport="tennis" class="sport-btn px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-medium">🎾 Թենիս</button>
        <button id="btn-steam-only" onclick="toggleSteamOnly()" class="px-2.5 py-1.5 rounded-xl bg-orange-500/15 text-orange-300 border border-orange-500/35 text-xs font-bold">🔥 Steam (<span id="steam-cnt">0</span>)</button>
        <button id="btn-promo-only" onclick="togglePromoOnly()" class="px-2.5 py-1.5 rounded-xl bg-emerald-500/15 text-emerald-300 border border-emerald-500/35 text-xs font-bold">🎯 1.53+ Շեմեր</button>
        <input id="team-search" type="text" placeholder="Որոնել թիմ (օր. Inter)..." oninput="renderMatches()"
          class="flex-1 min-w-[130px] px-3 py-1.5 rounded-xl bg-slate-900/90 border border-slate-800 text-xs text-white placeholder-slate-500 focus:outline-none focus:border-cyan-400" />
      </div>
      <div class="px-3 py-2 rounded-xl bg-slate-950/75 border border-emerald-500/20 text-[11px] text-slate-300 flex flex-wrap items-center justify-between gap-1.5">
        <span>🛡️ <b class="text-emerald-300">Quant v24</b>՝ 100% Իրական շուկա • Top-Down Sharp (≥+2% EV) • Քարտեր v3 (1.83) • Spread = Shadow</span>
        <span class="text-amber-300 font-semibold">NBA Home +2.30 • Զոմբի մաքրում • Telegram Push</span>
      </div>
      <div id="league-bar" class="hidden flex flex-wrap gap-1.5 text-[11px]"></div>
    </div>

    <section id="view-matches" class="space-y-4"></section>
    <section id="view-bets" class="hidden space-y-3"></section>
    <section id="view-backtest" class="hidden space-y-3"></section>
    <section id="view-audit" class="hidden space-y-3"></section>
  </div>

  <script>
    let allMatches = [];
    let activeMain = 'matches';
    let activeSport = 'all';
    let activeLeague = 'ALL';
    let onlySteam = false;
    let onlyPromo = false;
    let subTabs = {};
    function toggleSteamOnly() {
      onlySteam = !onlySteam;
      if (onlySteam) onlyPromo = false;
      updateQuickFilterStyles();
      renderMatches();
    }
    function togglePromoOnly() {
      onlyPromo = !onlyPromo;
      if (onlyPromo) onlySteam = false;
      updateQuickFilterStyles();
      renderMatches();
    }
    function updateQuickFilterStyles() {
      const bs = document.getElementById('btn-steam-only');
      const bp = document.getElementById('btn-promo-only');
      if (bs) bs.className = onlySteam ? 'px-2.5 py-1.5 rounded-xl bg-orange-500 text-slate-950 font-extrabold text-xs' : 'px-2.5 py-1.5 rounded-xl bg-orange-500/15 text-orange-300 border border-orange-500/35 text-xs font-bold';
      if (bp) bp.className = onlyPromo ? 'px-2.5 py-1.5 rounded-xl bg-emerald-500 text-slate-950 font-extrabold text-xs' : 'px-2.5 py-1.5 rounded-xl bg-emerald-500/15 text-emerald-300 border border-emerald-500/35 text-xs font-bold';
    }
    let evState = {};
    const FB_LEAGUES = ['ALL','UCL','UEL','UECL','EPL','LaLiga','SerieA','Bundesliga','Ligue1','Netherlands','Portugal','Belgium','Turkey'];

    function setSub(id, tab) { subTabs[id] = tab; renderMatches(); }
    function setLeague(lg) { activeLeague = lg; renderLeagueBar(); renderMatches(); }

    function switchMain(view) {
      activeMain = view;
      ['matches','bets','backtest','audit'].forEach(v => {
        document.getElementById('view-' + v).classList.toggle('hidden', v !== view);
        const btn = document.getElementById('nav-' + v);
        btn.className = v === view ? 'px-3 py-1.5 rounded-xl pill-active text-xs' : 'px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-semibold';
      });
      document.getElementById('filter-bar').classList.toggle('hidden', view !== 'matches');
      if (view === 'matches') loadMatches();
      if (view === 'bets') loadBets();
      if (view === 'backtest' || view === 'audit') loadAudit();
    }

    function renderLeagueBar() {
      const lb = document.getElementById('league-bar');
      if (activeSport !== 'football') { lb.classList.add('hidden'); return; }
      lb.classList.remove('hidden');
      lb.innerHTML = FB_LEAGUES.map(lg => {
        const cnt = lg === 'ALL' ? allMatches.filter(m => m.sport === 'football').length : allMatches.filter(m => m.league === lg).length;
        const on = activeLeague === lg;
        return `<button onclick="setLeague('${lg}')" class="px-2.5 py-1 rounded-lg ${on?'bg-emerald-500 text-slate-950 font-bold':'bg-slate-900 text-slate-300 border border-slate-800'}">${lg === 'ALL' ? 'Բոլորը' : lg} (${cnt})</button>`;
      }).join('');
    }

    async function loadMatches() {
      const [mRes, bRes] = await Promise.all([fetch('/api/matches'), fetch('/api/bets')]);
      const data = await mRes.json();
      const bData = await bRes.json();
      allMatches = data.matches || [];
      const sm = data.sync_meta || {};
      const fbCnt = allMatches.filter(m => m.sport === 'football').length;
      const nbaCnt = allMatches.filter(m => m.sport === 'nba').length;
      const tenCnt = allMatches.filter(m => m.sport === 'tennis').length;
      document.getElementById('kpi-fb').textContent = fbCnt;
      document.getElementById('kpi-nba').textContent = nbaCnt;
      const teEl = document.getElementById('kpi-ten');
      if (teEl) teEl.textContent = tenCnt;
      document.getElementById('kpi-open').textContent = bData.auto_summary?.open ?? bData.summary?.open ?? 0;
      const roi = bData.auto_summary?.roi_pct ?? bData.summary?.roi_pct ?? 0;
      const roiEl = document.getElementById('kpi-roi');
      roiEl.textContent = `${roi > 0 ? '+' : ''}${roi}%`;
      roiEl.className = `text-sm font-extrabold ${roi >= 0 ? 'text-emerald-300' : 'text-rose-400'}`;
      const ecoLbl = sm.sharp_mode ? ` • ${sm.sharp_mode}` : (sm.sharp_eco ? ' • Էկո 12ժ' : '');
      const sharpTxt = (sm.sharp_status === 'OK' || (sm.sharp_matched || 0) > 0)
        ? `Sharp ${sm.sharp_matched || 0} (մնաց ${sm.sharp_remaining}${ecoLbl})`
        : `Sharp՝ ${sm.sharp_status || 'անջատված'}${sm.sharp_remaining && sm.sharp_remaining !== '—' ? ` (մնաց ${sm.sharp_remaining})` : ''}`;
      document.getElementById('sync-status').textContent =
        `Թարմացում՝ ${sm.last_sync || '—'} • ESPN ${sm.espn_ok || 0}/${sm.espn_total || 12} • ${sharpTxt} • NBA ${sm.nba_http}`;
      const sc = document.getElementById('steam-cnt');
      if (sc) sc.textContent = allMatches.filter(m => m.sharp && m.sharp.has_steam).length;
      renderLeagueBar();
      renderMatches();
    }

    function updateEvCalc(mid) {
      const m = allMatches.find(x => x.id === mid);
      if (!m) return;
      const sel = document.getElementById('ev-sel-' + mid);
      const inp = document.getElementById('ev-odd-' + mid);
      const out = document.getElementById('ev-out-' + mid);
      const mk = m.fair.ev_markets[parseInt(sel.value || '0', 10)];
      const book = parseFloat(inp.value);
      evState[mid] = { idx: sel.value, book: inp.value };
      if (!book || book <= 1.01) {
        out.innerHTML = `<span class="text-slate-400">Մուտքագրիր բուքմեյքերի գործակիցը (Fair՝ <b class="text-cyan-300">${mk.fair_odd}</b>)</span>`;
        return;
      }
      const ev = (mk.prob * book - 1.0) * 100.0;
      const fullKelly = ((mk.prob * (book - 1.0)) - (1.0 - mk.prob)) / (book - 1.0);
      const qKelly = Math.max(0, Math.min(5.0, fullKelly * 25.0));
      const lowOddWarn = book < 1.50 ? ' <span class="text-rose-300 font-bold">• ⚠️ &lt;1.50 (ակցիային չի մասնակցում)</span>' : '';
      if (ev > 16.0) {
        out.innerHTML = `<span class="text-amber-300 font-bold">⚠️ +${ev.toFixed(1)}% EV • ՍՏՈՒԳԻՐ ԿԱԶՄԵՐԸ</span> <span class="text-slate-300">(շատ մեծ շեղում՝ հնարավոր է նորություն)</span>${lowOddWarn}`;
      } else if (ev >= 1.5) {
        out.innerHTML = `<span class="text-emerald-300 font-bold">🟢 +${ev.toFixed(1)}% EV • ԿՐԿՆԱԿԻ ՊԼՅՈՒՍ</span> <span class="text-slate-200">(գործակից + Ոսկե հարված • Kelly <b class="text-white">${qKelly.toFixed(1)}%</b>)</span>${lowOddWarn}`;
      } else if (ev >= -1.5) {
        out.innerHTML = `<span class="text-cyan-300 font-bold">🟡 ${ev >= 0 ? '+' : ''}${ev.toFixed(1)}% EV • ԱԿՑԻԱՅԻ ՇՐՋԱՆԱՌՈՒԹՅՈՒՆ</span> <span class="text-slate-300">(~0% մարժա → Ոսկե հարվածը մաքուր պլյուս է)</span>${lowOddWarn}`;
      } else {
        out.innerHTML = `<span class="text-rose-400 font-bold">🔴 ${ev.toFixed(1)}% EV • ԲԱՑ ԹՈՂ</span> <span class="text-slate-400">(կանտորայի մարժան ուտում է ակցիան • շեմը ≥ ${Math.max(1.50, mk.fair_odd * 0.985).toFixed(2)})</span>${lowOddWarn}`;
      }
    }

    async function saveBetFromCard(mid) {
      const m = allMatches.find(x => x.id === mid);
      if (!m) return;
      const sel = document.getElementById('ev-sel-' + mid);
      const book = parseFloat(document.getElementById('ev-odd-' + mid).value);
      const stake = parseFloat(document.getElementById('ev-stk-' + mid).value || '1');
      const mk = m.fair.ev_markets[parseInt(sel.value || '0', 10)];
      if (!book || book <= 1.01) { alert('Նախ մուտքագրիր բուքմեյքերի գործակիցը'); return; }
      const res = await fetch('/api/bets', {
        method: 'POST', headers: {'Content-Type':'application/json'},
        body: JSON.stringify({
          match_id: m.id, sport: m.sport, league: m.league,
          match_label: `${m.home_team} vs ${m.away_team}`,
          market_label: mk.label.replace('★ ', ''), pick_code: mk.code,
          fair_odd: mk.fair_odd, book_odd: book, stake: stake || 1.0
        })
      });
      if (res.ok) {
        const btn = document.getElementById('ev-btn-' + mid);
        btn.textContent = '✓ Գրանցվեց';
        btn.className = 'px-3 py-1.5 rounded-lg bg-emerald-500 text-slate-950 font-bold text-xs';
        setTimeout(() => { loadMatches(); }, 700);
      }
    }

    function renderMatches() {
      const box = document.getElementById('view-matches');
      const q = (document.getElementById('team-search')?.value || '').trim().toLowerCase();
      let list = activeSport === 'all' ? allMatches : allMatches.filter(m => m.sport === activeSport);
      if (activeSport === 'football' && activeLeague !== 'ALL') list = list.filter(m => m.league === activeLeague);
      if (onlySteam) list = list.filter(m => m.sharp && m.sharp.has_steam);
      if (onlyPromo) list = list.filter(m => m.sharp && (m.sharp.promo_targets || []).length > 0);
      if (q) list = list.filter(m => (m.home_team + ' ' + m.away_team + ' ' + m.league_label).toLowerCase().includes(q));
      // Auto-pin 🔥 STEAM matches to the very top, then Sharp 1.53+ targets
      list = [...list].sort((a, b) => {
        const as = (a.sharp && a.sharp.has_steam) ? 0 : ((a.sharp && (a.sharp.promo_targets || []).length) ? 1 : 2);
        const bs = (b.sharp && b.sharp.has_steam) ? 0 : ((b.sharp && (b.sharp.promo_targets || []).length) ? 1 : 2);
        return as - bs;
      });

      if (!list.length) {
        box.innerHTML = '<div class="glass rounded-2xl p-6 text-center text-xs text-slate-400">Այս ֆիլտրով առաջիկա խաղեր չկան (համակարգը թարմացնում է ամեն 15 րոպեն մեկ)։</div>';
        return;
      }

      box.innerHTML = list.map(m => {
        const f = m.fair;
        const v = f.verdict;
        const isFb = m.sport === 'football';
        const isTen = m.sport === 'tennis';
        const tab = subTabs[m.id] || 'positions';
        const savedEv = evState[m.id] || { idx: '0', book: '' };

        let body = '';
        if (tab === 'positions') {
          if (m.sharp) {
            const sh = m.sharp;
            const p1 = sh.nv_1 ? (100 / sh.nv_1).toFixed(1) : null;
            const px = sh.nv_x ? (100 / sh.nv_x).toFixed(1) : null;
            const p2 = sh.nv_2 ? (100 / sh.nv_2).toFixed(1) : null;
            body = `
              <div class="space-y-2.5 tabular-nums">
                <div class="p-3 rounded-xl ${sh.has_steam ? 'bg-orange-500/12 border border-orange-400/50' : 'bg-slate-950/80 border border-amber-500/35'} space-y-2.5">
                  <div class="flex flex-wrap justify-between items-center gap-1">
                    <span class="text-[11px] font-extrabold uppercase tracking-wider text-amber-300">⚡ Իրական Շուկա (${sh.source})</span>
                    <span class="text-[10px] text-slate-400">${sh.updated || ''}</span>
                  </div>
                  ${sh.nv_1 && sh.nv_2 ? (sh.nv_x ? `
                    <div class="w-full h-1.5 rounded-full bg-slate-800 overflow-hidden flex">
                      <div style="width:${p1}%" class="bg-cyan-400"></div>
                      <div style="width:${px}%" class="bg-slate-500"></div>
                      <div style="width:${p2}%" class="bg-emerald-400"></div>
                    </div>
                    <div class="grid grid-cols-3 gap-2 text-center">
                      <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">1 (Տանտեր)</div><div class="text-sm font-black text-white">${sh.nv_1}</div><div class="text-[10px] text-cyan-300">${p1}%</div></div>
                      <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">X (Ոչ-ոքի)</div><div class="text-sm font-black text-white">${sh.nv_x}</div><div class="text-[10px] text-slate-300">${px}%</div></div>
                      <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">2 (Հյուր)</div><div class="text-sm font-black text-white">${sh.nv_2}</div><div class="text-[10px] text-emerald-300">${p2}%</div></div>
                    </div>
                    ${sh.nv_1x || sh.nv_x2 || sh.nv_o25 || sh.nv_o_tot || sh.nv_sp_h ? `
                      <div class="flex flex-wrap gap-1.5 text-[10px] text-slate-300">
                        ${sh.nv_1x ? `<span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">1X: <b class="text-white">${sh.nv_1x}</b></span>` : ''}
                        ${sh.nv_x2 ? `<span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">X2: <b class="text-white">${sh.nv_x2}</b></span>` : ''}
                        ${sh.nv_o25 ? `<span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800 text-cyan-300">O2.5: <b>${sh.nv_o25}</b> / U2.5: <b>${sh.nv_u25}</b></span>` : ''}
                        ${sh.nv_o_tot && sh.tot_line != 2.5 ? `<span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800 text-cyan-300">O${sh.tot_line}: <b>${sh.nv_o_tot}</b> / U${sh.tot_line}: <b>${sh.nv_u_tot}</b></span>` : ''}
                        ${sh.nv_sp_h ? `<span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800 text-emerald-300">Ֆորա (${sh.sp_line > 0 ? '+' : ''}${sh.sp_line}): <b>${sh.nv_sp_h}</b> / <b>${sh.nv_sp_a}</b></span>` : ''}
                      </div>` : ''}
                  ` : `
                    <div class="w-full h-1.5 rounded-full bg-slate-800 overflow-hidden flex">
                      <div style="width:${p1}%" class="bg-cyan-400"></div>
                      <div style="width:${p2}%" class="bg-amber-400"></div>
                    </div>
                    <div class="grid grid-cols-2 gap-2 text-center">
                      <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">${isTen ? m.home_team + ' (1)' : '1 (Տանտեր)'}</div><div class="text-sm font-black text-white">${sh.nv_1}</div><div class="text-[10px] text-cyan-300">${p1}%</div></div>
                      <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">${isTen ? m.away_team + ' (2)' : '2 (Հյուր)'}</div><div class="text-sm font-black text-white">${sh.nv_2}</div><div class="text-[10px] text-amber-300">${p2}%</div></div>
                    </div>
                    ${sh.nv_sp_h ? `<div class="text-[11px] text-emerald-300">Ֆորա (${sh.sp_line > 0 ? '+' : ''}${sh.sp_line}): Տ <b>${sh.nv_sp_h}</b> / Հ <b>${sh.nv_sp_a}</b></div>` : ''}
                    ${sh.nv_o_tot ? `<div class="text-[11px] text-cyan-300">Տոտալ (${sh.tot_line}): Over <b>${sh.nv_o_tot}</b> / Under <b>${sh.nv_u_tot}</b></div>` : ''}
                  `) : ''}
                  ${(sh.steams || []).length ? `<div class="px-2.5 py-1.5 rounded-lg bg-orange-500/20 border border-orange-400/40 text-[11px] font-extrabold text-orange-200">${sh.steams.join(' • ')}</div>` : ''}
                  ${(sh.promo_targets || []).length ? `
                    <div class="pt-1.5 border-t border-amber-500/20 space-y-1.5">
                      <div class="text-[10px] font-bold text-emerald-300 uppercase tracking-wider">🎯 Սպորտպոտ12 Շեմեր (Աջարաբեթի համար)</div>
                      <div class="grid grid-cols-1 sm:grid-cols-2 gap-1.5">
                        ${sh.promo_targets.map(t => `
                          <div class="flex items-center justify-between px-2.5 py-1.5 rounded-lg ${t.is_steam ? 'bg-orange-500/20 border border-orange-400/50' : 'bg-slate-900 border border-slate-800'} text-[11px]">
                            <span class="font-bold text-white">${t.is_steam ? '🔥 ' : (t.is_top ? '★ ' : '')}${t.label}${t.model_ok ? ' <span class="text-[9px] px-1 py-0.5 rounded bg-emerald-500/20 text-emerald-300">✓ Մոդել</span>' : ''}</span>
                            <span class="flex items-center gap-1.5">
                              <span class="text-cyan-300">-1.5%՝ <b>≥${t.t0}</b></span>
                              <span class="text-emerald-300">+1.5%՝ <b>≥${t.t25}</b></span>
                            </span>
                          </div>`).join('')}
                      </div>
                    </div>` : `<div class="text-[11px] text-slate-400">1.53–2.40 գոտում ակցիայի շեմ չկա (չափազանց ցածր կամ բարձր գործակից)։</div>`}
                  ${sh.best_lines && Object.keys(sh.best_lines).length ? (() => {
                    const topShop = Object.entries(sh.best_lines)
                      .map(([k, v]) => ({ code: k, ...v }))
                      .filter(x => x.odd >= 1.50 && x.odd <= 3.50)
                      .sort((a, b) => b.ev_pct - a.ev_pct)
                      .slice(0, 3);
                    if (!topShop.length) return '';
                    return `
                      <div class="pt-1.5 border-t border-cyan-500/20 space-y-1">
                        <div class="text-[10px] font-bold text-cyan-300 uppercase tracking-wider">🛒 Line Shopping (10 բուքմեյքերի լավագույն գիծ)</div>
                        <div class="flex flex-wrap gap-1.5">
                          ${topShop.map(x => `
                            <button onclick="applyShopOdd('${m.id}','${x.code}',${x.odd})" class="px-2 py-1 rounded-lg bg-slate-900 hover:bg-slate-800 border ${x.ev_pct >= 0 ? 'border-emerald-500/50 text-emerald-200' : 'border-slate-700 text-slate-300'} text-[10px]">
                              <b>${x.code}</b>: <b class="text-white">${x.odd}</b> (${x.book}) <span class="${x.ev_pct >= 0 ? 'text-emerald-300 font-bold' : 'text-slate-400'}">${x.ev_pct >= 0 ? '+' : ''}${x.ev_pct}%</span>
                            </button>`).join('')}
                        </div>
                      </div>`;
                  })() : ''}
                </div>
              </div>`;
          } else {
            body = isTen ? `<div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 text-xs text-slate-400">Sharp գիծը դեռ բաց չէ։</div>` : `<div class="text-[10px] text-slate-400 px-1 pb-1">ℹ️ Նախնական մոդելային գնահատական (Sharp գիծը դեռ բաց չէ)</div>` + (isFb ? `
            <div class="space-y-2.5 tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-2">
                <div class="flex flex-wrap justify-between text-[11px] text-slate-400 font-semibold gap-1">
                  <span>Ելք (1X2)${f.elo_h && f.elo_a ? ` • Elo ${f.elo_h} vs ${f.elo_a}` : ''}</span>
                  <span class="text-cyan-300">Սպասվող գոլեր՝ ${f.lam_h} — ${f.lam_a}</span>
                </div>
                <div class="w-full h-1.5 rounded-full bg-slate-800 overflow-hidden flex">
                  <div style="width:${(f.p1*100).toFixed(1)}%" class="bg-cyan-400"></div>
                  <div style="width:${(f.px*100).toFixed(1)}%" class="bg-slate-500"></div>
                  <div style="width:${(f.p2*100).toFixed(1)}%" class="bg-emerald-400"></div>
                </div>
                <div class="grid grid-cols-3 gap-2 text-center">
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">1 (Տանտեր)</div><div class="text-sm font-black text-white">${f.odd1}</div><div class="text-[10px] text-cyan-300">${(f.p1*100).toFixed(1)}%</div></div>
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">X (Ոչ-ոքի)</div><div class="text-sm font-black text-white">${f.oddx}</div><div class="text-[10px] text-slate-300">${(f.px*100).toFixed(1)}%</div></div>
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">2 (Հյուր)</div><div class="text-sm font-black text-white">${f.odd2}</div><div class="text-[10px] text-emerald-300">${(f.p2*100).toFixed(1)}%</div></div>
                </div>
                <div class="flex flex-wrap gap-1.5 text-[10px] text-slate-300">
                  <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">1X: <b>${f.double_chance['1X']}</b></span>
                  <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">X2: <b>${f.double_chance['X2']}</b></span>
                  <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">DNB: Տ <b>${f.dnb.home}</b> / Հ <b>${f.dnb.away}</b></span>
                  <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">BTTS: <b>${f.btts.yes}</b></span>
                </div>
              </div>
              <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
                <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-cyan-300">Ասիական Ֆորա (${f.ah_line > 0 ? '+' : ''}${f.ah_line})</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Տանտեր</div><div class="font-bold text-white">${f.odd_ah_home}</div><div class="text-[10px] text-cyan-300">${(f.p_ah_home*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Հյուր</div><div class="font-bold text-white">${f.odd_ah_away}</div><div class="text-[10px] text-slate-300">${(f.p_ah_away*100).toFixed(1)}%</div></div>
                  </div>
                </div>
                <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-emerald-300">Գոլերի Տոտալ (${f.total_line}) • 1-ին խաղակես O0.5՝ ${f.first_half.o05}</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Over ${f.total_line}</div><div class="font-bold text-emerald-300">${f.odd_over}</div><div class="text-[10px] text-slate-300">${(f.p_over*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Under ${f.total_line}</div><div class="font-bold text-white">${f.odd_under}</div><div class="text-[10px] text-slate-300">${(f.p_under*100).toFixed(1)}%</div></div>
                  </div>
                </div>
              </div>
            </div>` : `
            <div class="space-y-2.5 tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-2">
                <div class="flex justify-between text-[11px] text-slate-400 font-semibold">
                  <span>Հաղթանակ (Moneyline)</span>
                  <span class="text-amber-300">Սպասվող հաշիվ՝ ${f.mu_h} — ${f.mu_a} (Pace ${f.pace})</span>
                </div>
                <div class="w-full h-1.5 rounded-full bg-slate-800 overflow-hidden flex">
                  <div style="width:${(f.p1*100).toFixed(1)}%" class="bg-cyan-400"></div>
                  <div style="width:${(f.p2*100).toFixed(1)}%" class="bg-amber-400"></div>
                </div>
                <div class="grid grid-cols-2 gap-2 text-center">
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">1 (Տանտեր)</div><div class="text-sm font-black text-white">${f.odd1}</div><div class="text-[10px] text-cyan-300">${(f.p1*100).toFixed(1)}%</div></div>
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">2 (Հյուր)</div><div class="text-sm font-black text-white">${f.odd2}</div><div class="text-[10px] text-amber-300">${(f.p2*100).toFixed(1)}%</div></div>
                </div>
              </div>
              <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
                <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-cyan-300">Ֆորա / Spread (${f.ah_line > 0 ? '+' : ''}${f.ah_line}) • 1-ին կես՝ ${f.first_half.spread}</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Տ (${f.ah_line > 0 ? '+' : ''}${f.ah_line})</div><div class="font-bold text-white">${f.odd_ah_home}</div><div class="text-[10px] text-cyan-300">${(f.p_ah_home*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Հ (${-f.ah_line > 0 ? '+' : ''}${-f.ah_line})</div><div class="font-bold text-white">${f.odd_ah_away}</div><div class="text-[10px] text-slate-300">${(f.p_ah_away*100).toFixed(1)}%</div></div>
                  </div>
                </div>
                <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-emerald-300">Տոտալ (${f.total_line}) • Թիմային՝ ${f.team_totals.home_line} / ${f.team_totals.away_line}</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Over ${f.total_line}</div><div class="font-bold text-emerald-300">${f.odd_over}</div><div class="text-[10px] text-slate-300">${(f.p_over*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Under ${f.total_line}</div><div class="font-bold text-white">${f.odd_under}</div><div class="text-[10px] text-slate-300">${(f.p_under*100).toFixed(1)}%</div></div>
                  </div>
                </div>
              </div>
            </div>`);
          }
        } else if (tab === 'specials' && isFb) {
          body = `
            <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5 text-xs tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-2">
                <div class="flex justify-between items-center">
                  <span class="font-bold text-cyan-300">Անկյունայիններ (Corners)</span>
                  <span class="text-[10px] px-1.5 py-0.5 rounded bg-slate-900 text-slate-300">Սպասվող՝ ${f.corners.exp_total} (${f.corners.exp_h}/${f.corners.exp_a})</span>
                </div>
                ${f.corners.ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>O/U ${r.line}</span><span>Over <b class="text-cyan-300">${r.odd_over}</b> (${(r.p_over*100).toFixed(0)}%) | Under <b>${r.odd_under}</b></span></div>`).join('')}
              </div>
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-2">
                <div class="flex justify-between items-center">
                  <span class="font-bold text-amber-300">Դեղին քարտեր v2 (NegBin)</span>
                  <span class="text-[10px] px-1.5 py-0.5 rounded bg-slate-900 text-slate-300">Սպասվող՝ ${f.cards.exp_total} (${f.cards.exp_h}/${f.cards.exp_a})</span>
                </div>
                ${(f.cards.tags && f.cards.tags.length) || f.cards.ref_name ? `<div class="flex flex-wrap gap-1 text-[10px]">${f.cards.ref_name ? `<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-200">🧑‍⚖️ ${f.cards.ref_name} (×${f.cards.ref_index})</span>` : ''}${(f.cards.tags||[]).map(tg => `<span class="px-1.5 py-0.5 rounded bg-slate-900 border border-slate-700 text-cyan-300">${tg}</span>`).join('')}</div>` : ''}
                ${f.cards.ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>O/U ${r.line}</span><span>Over <b class="text-amber-300">${r.odd_over}</b> (${(r.p_over*100).toFixed(0)}%) | Under <b>${r.odd_under}</b></span></div>`).join('')}
              </div>
            </div>`;
        } else if (tab === 'ladders' && !isTen) {
          body = `
            <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5 text-xs tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800">
                <div class="font-semibold text-cyan-300 mb-1.5">Ֆորայի սանդղակ</div>
                ${f.ah_ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>${r.line>0?'+':''}${r.line}</span><span>Տ <b>${r.odd_home}</b> (${(r.p_home*100).toFixed(0)}%) | Հ <b>${r.odd_away}</b></span></div>`).join('')}
              </div>
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800">
                <div class="font-semibold text-emerald-300 mb-1.5">Տոտալների սանդղակ</div>
                ${f.totals_ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>O/U ${r.line}</span><span>O <b>${r.odd_over}</b> (${(r.p_over*100).toFixed(0)}%) | U <b>${r.odd_under}</b></span></div>`).join('')}
              </div>
            </div>`;
        } else {
          body = m.players.length ? `
            <div class="grid grid-cols-1 sm:grid-cols-2 gap-2 text-xs">
              ${m.players.map(p => `
                <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800">
                  <div class="flex justify-between"><b class="text-white">${p.name}</b><span class="text-amber-300 text-[10px] font-semibold">${p.status}</span></div>
                  <div class="text-[11px] text-slate-400">${p.team}${p.desc ? ' • ' + p.desc : ''}</div>
                </div>`).join('')}
            </div>` : `
            <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 text-xs text-slate-400">
              Խաղացողների իրական վնասվածքներն ու կազմերը հայտնվում են խաղից առաջ (կեղծ տվյալներ չեն ցուցադրվում)։
            </div>`;
        }

        return `
          <article class="glass rounded-2xl p-4 space-y-3 ${m.sharp && m.sharp.has_steam ? 'steam-card' : ''}">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div>
                <span class="text-[10px] px-2 py-0.5 rounded-md bg-cyan-500/15 text-cyan-300 font-bold">${m.league_label}</span>
                <span class="text-[10px] px-1.5 py-0.5 rounded-md bg-slate-800 text-slate-300 font-semibold ml-1">${(m.stake_amd||100000)/1000}k ֏</span>
                ${m.sharp && m.sharp.has_steam ? '<span class="text-[10px] px-2 py-0.5 rounded-md bg-orange-500 text-slate-950 font-black ml-1">🔥 STEAM</span>' : ''}
                <span class="text-[11px] text-slate-400 ml-1.5 tabular-nums">${m.kickoff_time}</span>
                <h2 class="text-base font-extrabold text-white mt-1">${m.home_team} <span class="text-slate-500 font-normal">vs</span> ${m.away_team}</h2>
              </div>
              <div class="flex flex-wrap gap-1">
                <button onclick="setSub('${m.id}','positions')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='positions'?'pill-active':'bg-slate-900 text-slate-300'}">Հիմնական</button>
                ${isFb ? `<button onclick="setSub('${m.id}','specials')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='specials'?'pill-active':'bg-slate-900 text-amber-300'}">Անկյուն/Քարտ</button>` : ''}
                ${!m.sharp && !isTen ? `<button onclick="setSub('${m.id}','ladders')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='ladders'?'pill-active':'bg-slate-900 text-slate-300'}">Սանդղակ</button>` : ''}
                ${!isTen ? `<button onclick="setSub('${m.id}','players')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='players'?'pill-active':'bg-slate-900 text-slate-300'}">Խաղացողներ (${m.players.length})</button>` : ''}
              </div>
            </div>

            ${body}



            <div class="ev-bar rounded-xl p-3 space-y-2 text-xs">
              <div class="text-[10px] font-bold uppercase tracking-wider text-cyan-300">Արագ +EV & Kelly Հաշվիչ • Գրանցում Մատյանում</div>
              <div class="flex flex-wrap gap-1.5">
                <select id="ev-sel-${m.id}" onchange="updateEvCalc('${m.id}')" class="flex-1 min-w-[140px] px-2.5 py-1.5 rounded-lg bg-slate-950 border border-slate-700 text-white text-xs">
                  ${f.ev_markets.map((mk, idx) => `<option value="${idx}" ${String(idx)===String(savedEv.idx)?'selected':''}>${mk.label} (Fair ${mk.fair_odd})</option>`).join('')}
                </select>
                <input id="ev-odd-${m.id}" type="number" step="0.01" placeholder="Բուքմ. գործ." value="${savedEv.book}" oninput="updateEvCalc('${m.id}')"
                  class="w-24 px-2.5 py-1.5 rounded-lg bg-slate-950 border border-slate-700 text-white text-xs tabular-nums" />
                <input id="ev-stk-${m.id}" type="number" step="0.5" value="1" placeholder="Unit"
                  class="w-16 px-2 py-1.5 rounded-lg bg-slate-950 border border-slate-700 text-white text-xs tabular-nums" />
                <button id="ev-btn-${m.id}" onclick="saveBetFromCard('${m.id}')" class="px-3 py-1.5 rounded-lg bg-cyan-500/20 text-cyan-300 border border-cyan-500/40 font-bold text-xs">+ Մատյան</button>
              </div>
              <div id="ev-out-${m.id}" class="text-[11px] text-slate-400">Մուտքագրիր բուքմեյքերի գործակիցը՝ տեսնելու +EV և Kelly չափը։</div>
            </div>

            <div class="verdict-box rounded-xl p-3.5 space-y-2">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex items-center gap-1.5 flex-wrap">
                  <span class="text-[11px] font-bold uppercase tracking-wider text-emerald-300">Ամենաօբյեկտիվ վերջնական տարբերակ</span>
                  ${v.is_steam_pick ? '<span class="px-2 py-0.5 rounded-full bg-orange-500/25 text-orange-200 border border-orange-400/50 text-[10px] font-extrabold">🔥 SHARP STEAM</span>' : (v.is_golden ? '<span class="px-2 py-0.5 rounded-full bg-amber-400/20 text-amber-300 border border-amber-400/40 text-[10px] font-extrabold">🏆 ՈՍԿԵ ՄՈԴԵԼ</span>' : '')}
                  ${m.has_auto_bet ? `<span class="px-2 py-0.5 rounded-full bg-cyan-500/20 text-cyan-200 border border-cyan-400/40 text-[10px] font-extrabold">🤖 Ավտո${(m.auto_bet_picks||[]).length > 1 ? ` (${m.auto_bet_picks.length}×)` : ' $100'}</span>` : ''}
                </div>
                <span class="px-2.5 py-0.5 rounded-full bg-emerald-500/20 text-emerald-200 text-xs font-bold tabular-nums">Fair ${v.fair_odd} (${v.prob_pct}%)</span>
              </div>
              <div class="text-sm font-extrabold text-white">${v.pick}</div>
              ${m.has_auto_bet && (m.auto_bet_picks||[]).length ? `<div class="text-[11px] text-cyan-300">🤖 Բոտը դրել է (${m.auto_bet_picks.length})՝ <b>${m.auto_bet_picks.join(' • ')}</b></div>` : ''}
              <p class="text-xs text-slate-200 leading-relaxed">${v.reason} <span class="text-cyan-300 font-semibold">${v.value_rule}</span></p>
              <div class="pt-2 border-t border-emerald-500/20 text-[11px] text-slate-300 space-y-0.5">
                ${m.notes.map(n => `<div>• ${n}</div>`).join('')}
              </div>
            </div>
          </article>`;
      }).join('');
    }

    let betFilter = 'auto';
    let betScope = 'all';
    let cachedBetsData = null;
    function setBetFilter(f) { betFilter = f; renderBets(); }
    async function setBetScope(sc) { betScope = sc; await loadBets(); }

    async function loadBets() {
      const res = await fetch('/api/bets?scope=' + encodeURIComponent(betScope));
      cachedBetsData = await res.json();
      renderBets();
    }

    function _tagPill(tag) {
      if (tag === 'GOLDEN') return '<span class="px-1.5 py-0.5 rounded bg-amber-400/20 text-amber-300 text-[10px] font-bold ml-1">🏆 ՈՍԿԵ</span>';
      if (tag === 'SHARP_STEAM') return '<span class="px-1.5 py-0.5 rounded bg-orange-500/25 text-orange-200 text-[10px] font-bold ml-1">🔥 STEAM</span>';
      if (tag === 'SHARP') return '<span class="px-1.5 py-0.5 rounded bg-cyan-500/20 text-cyan-300 text-[10px] font-bold ml-1">⚡ SHARP</span>';
      if (tag === 'MODEL') return '<span class="px-1.5 py-0.5 rounded bg-slate-700/70 text-slate-200 text-[10px] font-bold ml-1">🧮 ՄՈԴԵԼ</span>';
      return '';
    }
    function _brkRows(arr) {
      if (!arr || !arr.length) return '<div class="text-slate-500 text-[11px]">Դեռ տվյալ չկա</div>';
      return arr.map(r => `
        <div class="flex justify-between items-center py-1 border-b border-slate-800/60 text-[11px] gap-2">
          <span class="text-slate-200 font-semibold">${r.name} <span class="text-slate-500">(${r.settled}/${r.total})</span></span>
          <span class="text-right">
            <span class="text-cyan-300">${r.win_rate}%</span> •
            <b class="${r.roi_pct>=0?'text-emerald-300':'text-rose-400'}">${r.roi_pct>0?'+':''}${r.roi_pct}%</b>
            <span class="text-slate-400 text-[10px]">(Աջ. ${r.adj_roi_pct>0?'+':''}${r.adj_roi_pct}%)</span>
          </span>
        </div>`).join('');
    }
    function renderBets() {
      const data = cachedBetsData;
      if (!data) return;
      const sumMap = { auto: data.auto_summary, shadow: data.shadow_summary, golden: data.golden_summary, sharp: data.sharp_summary, model: data.model_summary, manual: data.manual_summary };
      const s = sumMap[betFilter] || data.auto_summary;
      const isSim = betFilter !== 'manual';
      const list = (data.bets || []).filter(b => {
        if (betFilter === 'manual') return !b.is_auto;
        if (!b.is_auto) return false;
        if (betFilter === 'shadow') return (b.mode || 'live') === 'shadow';
        if ((b.mode || 'live') === 'shadow') return false;
        if (betFilter === 'golden') return b.source_tag === 'GOLDEN';
        if (betFilter === 'sharp') return b.source_tag === 'SHARP' || b.source_tag === 'SHARP_STEAM';
        if (betFilter === 'model') return (b.source_tag || 'MODEL') === 'MODEL';
        return true;
      }).slice(0, 150);
      const fmtAmd = n => (n > 0 ? '+' : '') + Math.round(n || 0).toLocaleString('en-US') + ' ֏';
      const unitLbl = isSim ? '$' : 'u';
      const box = document.getElementById('view-bets');
      box.innerHTML = `
        <div class="glass rounded-2xl p-4 space-y-3 tabular-nums">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div>
              <div class="text-sm font-extrabold text-white">Quant v24 Մատյան (100% Իրական Շուկա)</div>
              <div class="text-[11px] text-slate-400">Live՝ NBA ML/Տոտալ + Քարտեր (1.83) + Sharp ≥+2% EV • Shadow՝ Ֆորա/Spread + Ֆուտբ. 1X2</div>
            </div>
            <div class="flex flex-wrap gap-1 text-[11px]">
              <button onclick="setBetScope('v24')" class="px-2 py-1 rounded-lg ${betScope==='v24'?'bg-emerald-500 text-slate-950 font-extrabold':'bg-emerald-500/15 text-emerald-300 border border-emerald-500/30'}">✨ Միայն V24 (${data.v24_count||0})</button>
              <button onclick="setBetScope('all')" class="px-2 py-1 rounded-lg ${betScope==='all'?'bg-cyan-500 text-slate-950 font-extrabold':'bg-slate-900 text-slate-300 border border-slate-700'}">📊 Ամբողջը (${data.all_count||data.total_stored||0})</button>
              <button onclick="setBetFilter('auto')" class="px-2 py-1 rounded-lg ${betFilter==='auto'?'pill-active':'bg-slate-900 text-slate-300'}">🤖 Live</button>
              <button onclick="setBetFilter('shadow')" class="px-2 py-1 rounded-lg ${betFilter==='shadow'?'pill-active':'bg-slate-900 text-purple-300'}">👻 Shadow (${data.shadow_summary?.total||0})</button>
              <button onclick="setBetFilter('golden')" class="px-2 py-1 rounded-lg ${betFilter==='golden'?'pill-active':'bg-slate-900 text-amber-300'}">🏆 Ոսկե</button>
              <button onclick="setBetFilter('sharp')" class="px-2 py-1 rounded-lg ${betFilter==='sharp'?'pill-active':'bg-slate-900 text-cyan-300'}">⚡ Sharp</button>
              <button onclick="setBetFilter('model')" class="px-2 py-1 rounded-lg ${betFilter==='model'?'pill-active':'bg-slate-900 text-slate-200'}">🧮 Մոդել</button>
              <button onclick="setBetFilter('manual')" class="px-2 py-1 rounded-lg ${betFilter==='manual'?'pill-active':'bg-slate-900 text-slate-300'}">👤 Ձեռքով</button>
              <a href="/api/bets/export.csv" class="px-2 py-1 rounded-lg bg-emerald-500/15 text-emerald-300 border border-emerald-500/30 font-bold">📥 CSV</a>
              <button onclick="resetAutoBets()" class="px-2 py-1 rounded-lg bg-rose-500/15 text-rose-300 border border-rose-500/30 font-bold">🔄</button>
            </div>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-center text-xs">
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Ընդամենը / Բաց</div><div class="text-sm font-bold text-white">${s.total} / ${s.open}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Win Rate (${s.settled} փակ.)</div><div class="text-sm font-bold text-cyan-300">${s.win_rate}%</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Շահույթ (0% մարժա)</div><div class="text-sm font-bold ${s.profit>=0?'text-emerald-300':'text-rose-400'}">${s.profit>0?'+':''}${s.profit} ${unitLbl}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">ROI (0% մարժա)</div><div class="text-sm font-bold ${s.roi_pct>=0?'text-emerald-300':'text-rose-400'}">${s.roi_pct>0?'+':''}${s.roi_pct}%</div></div>
          </div>
          ${isSim ? `
          <div class="grid grid-cols-3 gap-2 text-center text-[11px]">
            <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800">
              <div class="text-[9px] text-slate-400">Աջարա (-2.5%)</div>
              <b class="${(s.adj_roi_pct||0)>=0?'text-emerald-300':'text-rose-400'}">${(s.adj_roi_pct||0)>0?'+':''}${s.adj_roi_pct||0}%</b>
            </div>
            <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800">
              <div class="text-[9px] text-slate-400">Շեմով (-1.5%)</div>
              <b class="${(s.thr_roi_pct||0)>=0?'text-emerald-300':'text-rose-400'}">${(s.thr_roi_pct||0)>0?'+':''}${s.thr_roi_pct||0}%</b>
            </div>
            <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800">
              <div class="text-[9px] text-slate-400">Միջին CLV (${s.clv_n||0})</div>
              <b class="${(s.avg_clv||0)>=0?'text-cyan-300':'text-rose-400'}">${s.avg_clv!==null && s.avg_clv!==undefined ? (s.avg_clv>0?'+':'')+s.avg_clv+'%' : '—'}</b>
            </div>
          </div>
          <div class="p-2.5 rounded-xl bg-slate-950/75 border border-emerald-500/20 text-[11px] flex flex-wrap justify-between gap-1.5">
            <span class="text-slate-300">֏ <b class="text-white">150k / 100k</b> համարժեք՝ <b class="${(s.amd_profit||0)>=0?'text-emerald-300':'text-rose-400'}">${fmtAmd(s.amd_profit)}</b> <span class="text-slate-400">(Աջ. ${fmtAmd(s.amd_adj_profit)})</span></span>
            <span class="text-cyan-300 font-semibold">Միջ. ${s.daily_avg_bets||0} խաղադր./օր • ~${((s.daily_avg_amd||0)/1000000).toFixed(2)} մլն ֏/օր</span>
          </div>
          <div class="grid grid-cols-3 gap-1.5 text-center text-[10px]">
            <div class="p-2 rounded-xl bg-slate-950/60 border border-slate-800/80">⚽ Ֆուտբ. <b class="${(data.football_summary?.roi_pct||0)>=0?'text-emerald-300':'text-rose-400'}">${(data.football_summary?.roi_pct||0)>0?'+':''}${data.football_summary?.roi_pct||0}%</b> (${data.football_summary?.settled||0}/${data.football_summary?.total||0})</div>
            <div class="p-2 rounded-xl bg-slate-950/60 border border-slate-800/80">🏀 NBA <b class="${(data.nba_summary?.roi_pct||0)>=0?'text-emerald-300':'text-rose-400'}">${(data.nba_summary?.roi_pct||0)>0?'+':''}${data.nba_summary?.roi_pct||0}%</b> (${data.nba_summary?.settled||0}/${data.nba_summary?.total||0})</div>
            <div class="p-2 rounded-xl bg-slate-950/60 border border-slate-800/80">🎾 Թենիս <b class="${(data.tennis_summary?.roi_pct||0)>=0?'text-emerald-300':'text-rose-400'}">${(data.tennis_summary?.roi_pct||0)>0?'+':''}${data.tennis_summary?.roi_pct||0}%</b> (${data.tennis_summary?.settled||0}/${data.tennis_summary?.total||0})</div>
          </div>
          <details class="rounded-xl bg-slate-950/60 border border-slate-800/80 p-2.5 text-xs">
            <summary class="cursor-pointer font-bold text-cyan-300">📊 Մանրամասն բացվածք (ըստ շուկայի, աղբյուրի և լիգայի)</summary>
            <div class="grid grid-cols-1 sm:grid-cols-3 gap-3 mt-2.5">
              <div><div class="text-[10px] font-bold text-amber-300 uppercase mb-1">Ըստ աղբյուրի</div>${_brkRows(data.by_source)}</div>
              <div><div class="text-[10px] font-bold text-emerald-300 uppercase mb-1">Ըստ շուկայի</div>${_brkRows(data.by_market)}</div>
              <div><div class="text-[10px] font-bold text-cyan-300 uppercase mb-1">Ըստ լիգայի</div>${_brkRows(data.by_league)}</div>
            </div>
          </details>` : ''}
        </div>
        ${(data.total_stored || 0) > 200 ? `<div class="text-[10px] text-slate-400 text-center">Վիճակագրությունը հաշված է բոլոր ${data.total_stored} խաղադրույքների վրա • ստորև ցուցադրված են վերջին ${list.length}-ը (ամբողջը՝ 📥 CSV)</div>` : ''}
        ${list.length ? list.map(b => {
          const u = b.is_auto ? '$' : 'u';
          return `
          <div class="glass rounded-xl p-3.5 text-xs space-y-2 tabular-nums">
            <div class="flex flex-wrap justify-between items-center gap-1">
              <div>
                <span class="px-1.5 py-0.5 rounded bg-slate-800 text-cyan-300 text-[10px] font-bold">${b.league}</span>
                ${_tagPill(b.source_tag)}
                <b class="text-white ml-1">${b.match_label}</b>
              </div>
              <span class="text-[10px] text-slate-400">${b.date}</span>
            </div>
            <div class="flex flex-wrap justify-between items-center gap-2">
              <div class="text-slate-300"><b>${b.market_label}</b> • Գործ. <b class="text-white">${b.book_odd}</b>${b.closing_odd ? ` • Փակ. <b class="text-cyan-300">${b.closing_odd}</b>` : ''}${b.clv_pct !== null && b.clv_pct !== undefined ? ` (<b class="${b.clv_pct>=0?'text-emerald-300':'text-rose-400'}">CLV ${b.clv_pct>0?'+':''}${b.clv_pct}%</b>)` : ''} • ${b.is_auto ? '$100' : b.stake + 'u'}${b.kelly_pct > 0 ? ` • Kelly ${b.kelly_pct}%` : ''}</div>
              ${b.status === 'open' ? `
                <div class="flex gap-1">
                  <button onclick="settleBet(${b.id},'won')" class="px-2 py-1 rounded bg-emerald-500/20 text-emerald-300 font-bold">Հաղթեց</button>
                  <button onclick="settleBet(${b.id},'lost')" class="px-2 py-1 rounded bg-rose-500/20 text-rose-300 font-bold">Պարտվեց</button>
                  <button onclick="settleBet(${b.id},'void')" class="px-2 py-1 rounded bg-slate-800 text-slate-300">Վերադ.</button>
                </div>` : `
                <span class="px-2 py-0.5 rounded-full font-bold ${b.status==='won'?'bg-emerald-500/20 text-emerald-300':(b.status==='lost'?'bg-rose-500/20 text-rose-300':'bg-slate-800 text-slate-300')}">${b.status==='won'?'+'+b.profit+u:(b.status==='lost'?b.profit+u:'Վերադարձ')}</span>`}
            </div>
          </div>`;
        }).join('') : '<div class="glass rounded-2xl p-6 text-center text-xs text-slate-400">Այս բաժնում դեռ խաղադրույք չկա։</div>'}`;
    }

    async function resetAutoBets() {
      if (!confirm('Մաքրե՞լ բոլոր Ավտո $100 սիմուլյացիայի խաղադրույքները և սկսել զրոյից (ձեռքով արվածները կպահպանվեն)։')) return;
      await fetch('/api/bets/reset-auto', { method: 'POST' });
      await loadBets();
      loadMatches();
    }

    async function settleBet(id, status) {
      await fetch(`/api/bets/${id}/settle`, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ status }) });
      loadBets();
    }

    function applyShopOdd(mid, code, oddVal) {
      const m = allMatches.find(x => x.id === mid);
      if (!m) return;
      const sel = document.getElementById('ev-sel-' + mid);
      const inp = document.getElementById('ev-odd-' + mid);
      if (!sel || !inp) return;
      const idx = (m.fair.ev_markets || []).findIndex(mk => mk.code === code || String(mk.code || '').startsWith(code + '_'));
      if (idx >= 0) sel.value = String(idx);
      inp.value = oddVal;
      updateEvCalc(mid);
    }

    async function testTelegram() {
      const btn = document.getElementById('btn-tg');
      if (btn) { btn.disabled = true; btn.textContent = '⏳'; }
      try {
        const res = await fetch('/api/telegram/test', { method: 'POST' });
        const d = await res.json().catch(() => ({}));
        alert(res.ok ? (d.detail || 'Ուղարկվեց') : (d.detail || 'Telegram բոտը դեռ կարգավորված չէ'));
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = '✈️ TG'; }
      }
    }

    async function resetCircuitBreaker() {
      if (!confirm('Վերականգնե՞լ Live ռեժիմը 7 օրով (Circuit Breaker-ի ժամանակավոր շրջանցում)։')) return;
      await fetch('/api/circuit-breaker/reset', { method: 'POST' });
      await loadAudit();
    }

    async function syncSharpNow() {
      const btn = document.getElementById('btn-sharp');
      if (btn) { btn.disabled = true; btn.textContent = '⏳...'; }
      try {
        const res = await fetch('/api/sync-sharp', { method: 'POST' });
        if (!res.ok) {
          const err = await res.json().catch(() => ({}));
          alert(err.detail || 'Նախ ավելացրու THE_ODDS_API_KEY-ը Render-ում');
        } else {
          const d = await res.json().catch(() => ({}));
          if (d.skipped && d.detail) alert(d.detail);
          await loadMatches();
        }
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = '⚡ Sharp'; }
      }
    }

    async function runBacktestNow() {
      const btn = document.getElementById('bt-run-btn');
      if (btn) { btn.disabled = true; btn.textContent = 'Հաշվարկվում է...'; }
      await fetch('/api/backtest-now', { method: 'POST' });
      await loadAudit();
    }

    async function loadAudit() {
      const res = await fetch('/api/audit');
      const data = await res.json();
      const bt = data.backtest;
      const mb = bt?.market_breakdown || {};
      const ou = mb.ou25 || {};
      const cor = mb.corners || {};
      const crd = mb.cards || {};
      const ov = data.audit.overall;

      document.getElementById('view-backtest').innerHTML = bt ? `
        <div class="glass rounded-2xl p-4 space-y-3 text-xs tabular-nums">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div>
              <div class="text-sm font-extrabold text-white">APEX v24 Backtest vs Pinnacle (${bt.season})</div>
              <div class="text-slate-400 text-[11px]">Walk-forward (${bt.total_matches} խաղ • Power Devig + Քարտեր v3 + Anti-Noise 3–14% EV)</div>
            </div>
            <button id="bt-run-btn" onclick="runBacktestNow()" class="px-3 py-1.5 rounded-lg bg-cyan-500/20 text-cyan-300 border border-cyan-500/30 font-bold">Թարմացնել Backtest</button>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-center">
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">1X2 Մոդելի RPS</div><div class="text-sm font-extrabold text-cyan-300">${bt.model_rps}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Pinnacle RPS</div><div class="text-sm font-extrabold text-white">${bt.pinnacle_rps}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">1X2 +EV (${bt.ev_bets} խաղ)</div><div class="text-sm font-extrabold ${bt.ev_roi_pct >= 0 ? 'text-emerald-300' : 'text-rose-400'}">${bt.ev_roi_pct > 0 ? '+' : ''}${bt.ev_roi_pct}%</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">O/U 2.5 +EV (${ou.bets || 0})</div><div class="text-sm font-extrabold ${(ou.roi_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-400'}">${(ou.roi_pct || 0) > 0 ? '+' : ''}${ou.roi_pct || 0}%</div></div>
          </div>

          <div class="grid grid-cols-1 sm:grid-cols-3 gap-2 text-center">
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800">
              <div class="text-[10px] text-slate-400">Տոտալ O/U 2.5 Brier (${ou.matches || 0})</div>
              <div class="text-xs font-bold text-white mt-0.5"><span class="text-cyan-300">${ou.model_brier || '—'}</span> vs Pinnacle ${ou.pinnacle_brier || '—'}</div>
            </div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800">
              <div class="text-[10px] text-slate-400">Անկյունայիններ O/U 9.5 (${cor.matches || 0})</div>
              <div class="text-xs font-bold text-emerald-300 mt-0.5">Hit ${cor.hit_rate_pct || 0}% • MAE ${cor.mae || '—'}</div>
            </div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800">
              <div class="text-[10px] text-slate-400">Քարտեր O/U 4.5 (${crd.matches || 0})</div>
              <div class="text-xs font-bold text-amber-300 mt-0.5">Hit ${crd.hit_rate_pct || 0}% • MAE ${crd.mae || '—'}</div>
            </div>
          </div>

          <div class="space-y-1">
            ${(bt.by_league || []).map(l => `
              <div class="flex flex-wrap justify-between items-center py-1.5 border-b border-slate-800/70 gap-1">
                <span class="font-bold text-white">${l.name} (${l.matches}) <span class="text-[10px] text-slate-500">HA ${l.home_adv || '—'}</span></span>
                <span class="text-slate-300">RPS <b class="text-cyan-300">${l.model_rps}</b> vs ${l.pinnacle_rps} • 1X2 <b class="${l.ev_roi_pct>=0?'text-emerald-300':'text-rose-400'}">${l.ev_roi_pct>0?'+':''}${l.ev_roi_pct}%</b> • O/U <b class="${(l.ou_roi_pct||0)>=0?'text-emerald-300':'text-rose-400'}">${(l.ou_roi_pct||0)>0?'+':''}${l.ou_roi_pct||0}%</b></span>
              </div>`).join('')}
          </div>
        </div>` : `
        <div class="glass rounded-2xl p-4 text-xs flex items-center justify-between">
          <span class="text-slate-400">Պատմական Backtest-ը դեռ պատրաստվում է...</span>
          <button id="bt-run-btn" onclick="runBacktestNow()" class="px-3 py-1.5 rounded-lg pill-active">Գործարկել Backtest</button>
        </div>`;

      const q22 = data.quant_v22 || {};
      const calRows = (q22.calibration || []).map(c => `
        <div class="flex justify-between py-1 border-b border-slate-800/60 text-[11px]">
          <span class="text-slate-300">${c.bucket} (${c.n} խաղ)</span>
          <span>Կանխ. <b class="text-cyan-300">${c.pred_pct}%</b> vs Իրական <b class="${c.diff_pct >= -2 ? 'text-emerald-300' : 'text-rose-400'}">${c.actual_pct}%</b> (${c.diff_pct > 0 ? '+' : ''}${c.diff_pct}%)</span>
        </div>`).join('');

      const clvS = q22.clv_sig || {};
      const rmc = q22.risk_mc || {};
      document.getElementById('view-audit').innerHTML = `
        <div class="glass rounded-2xl p-4 text-xs space-y-3 tabular-nums">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="text-sm font-extrabold text-white">Quant v24 Աուդիտ, CLV Ապացույց և Ռիսկ (v${data.weights.version})</div>
            <div class="flex gap-1.5">
              <span class="px-2 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 border border-emerald-500/30 text-[10px] font-bold">🛡️ Overfit Guard</span>
              <span class="px-2 py-0.5 rounded-full ${q22.tg_enabled ? 'bg-sky-500/15 text-sky-300 border-sky-500/30' : 'bg-slate-800 text-slate-400 border-slate-700'} border text-[10px] font-bold">✈️ TG: ${q22.tg_enabled ? 'ԱԿՏԻՎ' : 'ԱՆՋ.'}</span>
            </div>
          </div>
          ${q22.circuit_breaker ? `
            <div class="p-2.5 rounded-xl bg-rose-500/15 border border-rose-500/40 flex flex-wrap justify-between items-center gap-2">
              <span class="text-rose-200 font-bold">🛑 CIRCUIT BREAKER ԱԿՏԻՎ Է՝ ${q22.circuit_breaker_reason}</span>
              <button onclick="resetCircuitBreaker()" class="px-2.5 py-1 rounded-lg bg-rose-500 text-slate-950 font-extrabold text-[10px]">Վերականգնել Live-ը</button>
            </div>` : ''}
          <div class="text-slate-400">${ov ? `Ընդհանուր RPS՝ <b class="text-emerald-300">${ov.avg_rps}</b> • Brier՝ <b>${ov.avg_brier}</b> • Ավտո-վերլուծված՝ ${ov.count} խաղ` : 'Ամեն ավարտված խաղ ավտոմատ կվերլուծվի և կավելացվի այստեղ։'}</div>
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1">
              <div class="text-[10px] font-bold text-cyan-300 uppercase">📐 CLV Վիճակագրական Ապացույց (t-test)</div>
              <div class="text-[11px] text-white">Միջին CLV՝ <b>${clvS.mean !== null && clvS.mean !== undefined ? (clvS.mean > 0 ? '+' : '') + clvS.mean + '%' : '—'}</b> (n=${clvS.n || 0}) • t=<b>${clvS.t_stat ?? '—'}</b> • p=<b>${clvS.p_value ?? '—'}</b></div>
              <div class="text-[10px] text-slate-300">${clvS.verdict || 'Հավաքվում են փակման գծեր...'}</div>
            </div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1">
              <div class="text-[10px] font-bold text-amber-300 uppercase">🎲 Monte Carlo Ռիսկ (200 խաղի հորիզոն)</div>
              <div class="text-[11px] text-white">Ընթ. անկում՝ <b>${rmc.cur_dd_u ?? 0}u</b> • Մաքս.՝ <b>${rmc.max_dd_u ?? 0}u</b></div>
              <div class="text-[10px] text-slate-300">95% վատագույն անկում՝ <b class="text-amber-300">${rmc.mc_p95_dd_u !== null && rmc.mc_p95_dd_u !== undefined ? rmc.mc_p95_dd_u + 'u' : '—'}</b> • Պլյուսի հավ.՝ <b class="text-emerald-300">${rmc.mc_prob_profit_pct !== null && rmc.mc_prob_profit_pct !== undefined ? rmc.mc_prob_profit_pct + '%' : '—'}</b></div>
            </div>
          </div>
          <div class="flex flex-wrap gap-1.5 text-[10px] text-slate-300 pt-1">
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">Devig: <b class="text-cyan-300">${q22.devig_method || 'Power'}</b></span>
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">Քարտեր: <b class="text-amber-300">${q22.cards_dist || 'NegBin v2'}</b></span>
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">Մրցավարներ: <b class="text-emerald-300">${q22.referees_loaded || 0}</b></span>
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">Line Shop: <b class="text-cyan-300">${q22.line_shop_books || 10} բուքմ.</b></span>
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">NBA Home: <b>+${data.weights.nba_home_pts} pts</b></span>
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">Live Լիմիտ: <b>${q22.max_daily_live || 15}/օր</b></span>
          </div>
          ${calRows ? `<div class="pt-2 border-t border-slate-800"><div class="text-[10px] font-bold text-cyan-300 uppercase mb-1">Կալիբրացիայի ճշգրտություն (Կանխատեսված % vs Իրական %)</div>${calRows}</div>` : ''}
        </div>
        ${data.logs.map(l => `
          <div class="glass rounded-xl p-3.5 text-xs space-y-1">
            <div class="flex justify-between"><b class="text-white">${l.match_label}</b><span class="text-emerald-300">${l.verdict_text}</span></div>
            <div class="text-slate-400">${l.pred_summary} | ${l.actual_summary}</div>
            <div class="text-slate-300">RPS՝ <b>${l.rps_score}</b> • Brier՝ <b>${l.brier_score}</b> — ${l.adjustments}</div>
          </div>`).join('')}`;
    }

    document.getElementById('pin-form').addEventListener('submit', async (e) => {
      e.preventDefault();
      const res = await fetch('/api/auth', { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ pin: document.getElementById('pin-input').value }) });
      if (!res.ok) {
        document.getElementById('pin-err').textContent = 'Սխալ PIN կոդ';
        document.getElementById('pin-err').classList.remove('hidden');
        return;
      }
      document.getElementById('login-screen').classList.add('hidden');
      document.getElementById('main-app').classList.remove('hidden');
      loadMatches();
      setInterval(() => { if (activeMain === 'matches') loadMatches(); }, 45000);
    });

    setInterval(() => {
      if (activeMain === 'matches' && !document.getElementById('main-app').classList.contains('hidden')) {
        loadMatches();
      }
    }, 180000);

    document.querySelectorAll('.sport-btn').forEach(btn => {
      btn.addEventListener('click', () => {
        activeSport = btn.dataset.sport;
        activeLeague = 'ALL';
        document.querySelectorAll('.sport-btn').forEach(b => {
          b.className = b.dataset.sport === activeSport ? 'sport-btn px-3 py-1.5 rounded-xl pill-active text-xs' : 'sport-btn px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-medium';
        });
        renderLeagueBar();
        renderMatches();
      });
    });
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def home():
    return EMBEDDED_HTML