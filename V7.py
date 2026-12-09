import asyncio
import csv
import io
import json
import math
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from sqlalchemy import Boolean, Column, DateTime, Float, Integer, JSON, String, Text, create_engine, text
from sqlalchemy.orm import Session, declarative_base, sessionmaker

load_dotenv()

# =============================================================================
# 1. CONFIG & DATABASE — FairLine Pro v7.0 QUANT EDITION
#    ESPN Single-Date + Standings (All-8 Football) + Football-Data (Shots/Corners/Cards/Backtest)
#    + Understat (NPxG/PPDA) + BALLDONTLIE (NBA) + Bet Tracker + +EV/Kelly
# =============================================================================
DATABASE_URL = os.getenv("DATABASE_URL", "").strip() or "sqlite:///./fairline_v7.db"
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

BALLDONTLIE_API_KEY = os.getenv("BALLDONTLIE_API_KEY", "").strip()
ANALYST_PIN = os.getenv("ANALYST_PIN", "2026").strip()
YEREVAN_TZ = timezone(timedelta(hours=4))

BROWSER_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, text/html, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

ESPN_LEAGUES: List[Dict[str, Any]] = [
    {"slug": "uefa.champions", "code": "UCL", "name": "Չեմպիոնների լիգա (UCL)", "avg_goals": 1.50, "avg_corners": 9.8, "avg_cards": 4.2},
    {"slug": "uefa.europa", "code": "UEL", "name": "Եվրոպա լիգա (UEL)", "avg_goals": 1.44, "avg_corners": 9.6, "avg_cards": 4.5},
    {"slug": "uefa.europa.conf", "code": "UECL", "name": "Կոնֆերենցիաների լիգա (UECL)", "avg_goals": 1.42, "avg_corners": 9.4, "avg_cards": 4.4},
    {"slug": "eng.1", "code": "EPL", "name": "Անգլիա • Premier League", "avg_goals": 1.48, "avg_corners": 10.4, "avg_cards": 4.3},
    {"slug": "esp.1", "code": "LaLiga", "name": "Իսպանիա • La Liga", "avg_goals": 1.33, "avg_corners": 9.3, "avg_cards": 4.8},
    {"slug": "ita.1", "code": "SerieA", "name": "Իտալիա • Serie A", "avg_goals": 1.35, "avg_corners": 9.5, "avg_cards": 4.4},
    {"slug": "ger.1", "code": "Bundesliga", "name": "Գերմանիա • Bundesliga", "avg_goals": 1.60, "avg_corners": 9.9, "avg_cards": 4.1},
    {"slug": "fra.1", "code": "Ligue1", "name": "Ֆրանսիա • Ligue 1", "avg_goals": 1.38, "avg_corners": 9.4, "avg_cards": 4.0},
]

FDATA_LEAGUES: Dict[str, Dict[str, Any]] = {
    "E0": {"code": "EPL", "name": "Premier League", "avg_goals": 1.48},
    "SP1": {"code": "LaLiga", "name": "La Liga", "avg_goals": 1.33},
    "I1": {"code": "SerieA", "name": "Serie A", "avg_goals": 1.35},
    "D1": {"code": "Bundesliga", "name": "Bundesliga", "avg_goals": 1.60},
    "F1": {"code": "Ligue1", "name": "Ligue 1", "avg_goals": 1.38},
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
}

connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

CACHE: Dict[str, Any] = {"matches_payload": None, "matches_ts": 0.0}
SYNC_META: Dict[str, Any] = {
    "last_sync": "Թարմացվում է...",
    "nba_http": "—",
    "espn_ok": 0,
    "espn_total": len(ESPN_LEAGUES),
    "espn_diag": "—",
    "fdata_teams": 0,
    "fdata_season": "—",
    "fdata_diag": "—",
    "understat_teams": 0,
    "auto_settled": 0,
}
FDATA_TEAM_STATS: Dict[str, Dict[str, Any]] = {}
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
    nba_home_pts = Column(Float, default=2.60)
    nba_b2b_penalty = Column(Float, default=2.10)
    nba_margin_sigma = Column(Float, default=11.8)
    nba_total_sigma = Column(Float, default=16.4)
    version = Column(Float, default=7.0)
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
    created_at = Column(DateTime, default=datetime.utcnow)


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
    s = re.sub(r"[^a-z0-9\s]", " ", (name or "").lower())
    s = re.sub(r"\b(fc|cf|sc|ac|as|ss|ud|cd|rcd|rc|ca|sv|vfb|vfl|tsg|fsv|rb|afc|ogc|osc|aj)\b", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return TEAM_ALIASES.get(s, s)


def _safe_float(val: Any) -> Optional[float]:
    try:
        if val is None or str(val).strip() == "":
            return None
        return float(val)
    except Exception:
        return None


def _current_season_codes(today: date) -> Tuple[int, List[str]]:
    start_yr = today.year if today.month >= 7 else today.year - 1
    c1 = f"{start_yr % 100:02d}{(start_yr + 1) % 100:02d}"
    c2 = f"{(start_yr - 1) % 100:02d}{start_yr % 100:02d}"
    return start_yr, [c1, c2]


# =============================================================================
# 2. QUANT PRICING ENGINES (GOALS + CORNERS + CARDS + NBA + OBJECTIVE VERDICT)
# =============================================================================
def _poisson_pmf(k: int, lam: float) -> float:
    return (1.0 if k == 0 else 0.0) if lam <= 0 else (math.exp(-lam) * (lam ** k)) / math.factorial(k)


def _poisson_over(lam: float, line: float) -> float:
    under = sum(_poisson_pmf(k, lam) for k in range(int(math.floor(line)) + 1))
    return max(0.01, min(0.99, 1.0 - under))


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _to_fair_odd(prob: float) -> float:
    return round(1.0 / max(0.005, min(0.995, prob)), 2)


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
    avg = max(0.8, m.league_avg_goals)
    ctx_h = (1 + m.home_lineup * w["lineup_impact_scale"]) * (1 + m.home_rest * w["fatigue_impact"]) * (1 + m.motivation * 0.02)
    ctx_a = (1 + m.away_lineup * w["lineup_impact_scale"]) * (1 + m.away_rest * w["fatigue_impact"]) * (1 + m.motivation * 0.015)
    lam_h = max(0.20, avg * (m.home_npxg / avg) * (m.away_xga / avg) * w["football_home_adv"] * ctx_h)
    lam_a = max(0.20, avg * (m.away_npxg / avg) * (m.home_xga / avg) * ctx_a)
    mat = _build_matrix(lam_h, lam_a, w["dixon_coles_rho"], 8)

    p1 = sum(mat[i][j] for i in range(9) for j in range(9) if i > j)
    px = sum(mat[i][j] for i in range(9) for j in range(9) if i == j)
    p2 = sum(mat[i][j] for i in range(9) for j in range(9) if i < j)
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

    em = m.extra_metrics or {}
    c_h = float(em.get("exp_corners_h", 5.2))
    c_a = float(em.get("exp_corners_a", 4.4))
    c_tot = round(c_h + c_a, 1)
    y_h = float(em.get("exp_cards_h", 2.0))
    y_a = float(em.get("exp_cards_a", 2.3))
    y_tot = round(y_h + y_a, 1)

    corners_ladder = []
    for ln in [7.5, 8.5, 9.5, 10.5, 11.5]:
        po = _poisson_over(c_tot, ln)
        corners_ladder.append({"line": ln, "p_over": round(po, 4), "p_under": round(1 - po, 4), "odd_over": _to_fair_odd(po), "odd_under": _to_fair_odd(1 - po)})
    main_cor = min(corners_ladder, key=lambda x: abs(x["p_over"] - 0.5))

    cards_ladder = []
    for ln in [2.5, 3.5, 4.5, 5.5]:
        po = _poisson_over(y_tot, ln)
        cards_ladder.append({"line": ln, "p_over": round(po, 4), "p_under": round(1 - po, 4), "odd_over": _to_fair_odd(po), "odd_under": _to_fair_odd(1 - po)})
    main_crd = min(cards_ladder, key=lambda x: abs(x["p_over"] - 0.5))

    candidates = [
        {"code": "1", "market": f"{m.home_team} Հաղթանակ (1)", "prob": p1, "odd": _to_fair_odd(p1), "reason": f"Տանտերերի սպասվող գոլերի առավելությունը ({lam_h:.2f} vs {lam_a:.2f}) ձևավորում է հստակ ուժային գերազանցություն։"},
        {"code": "2", "market": f"{m.away_team} Հաղթանակ (2)", "prob": p2, "odd": _to_fair_odd(p2), "reason": f"Հյուրերը գերազանցում են սպասվող գոլերով ({lam_a:.2f} vs {lam_h:.2f})՝ անգամ արտագնա դաշտում։"},
        {"code": "1X", "market": f"{m.home_team} Չի պարտվի (1X)", "prob": p1 + px, "odd": _to_fair_odd(p1 + px), "reason": "Տանտերերի հավասարակշռված պաշտպանությունը նվազագույնի է հասցնում պարտության ռիսկը։"},
        {"code": "X2", "market": f"{m.away_team} Չի պարտվի (X2)", "prob": p2 + px, "odd": _to_fair_odd(p2 + px), "reason": "Հյուրերի կայուն գոլային պոտենցիալը ապահովում է կրկնակի ելքի բարձր հավանականություն։"},
        {"code": "O2.5", "market": "Ընդհանուր Տոտալ Over 2.5", "prob": p_o25, "odd": _to_fair_odd(p_o25), "reason": f"Սպասվող ընդհանուր գոլերը ({lam_h + lam_a:.2f}) բարձր են՝ երկու կողմից ստեղծվող պահերի հաշվին։"},
        {"code": "U2.5", "market": "Ընդհանուր Տոտալ Under 2.5", "prob": p_u25, "odd": _to_fair_odd(p_u25), "reason": f"Փակ ու կարգապահ խաղի պրոֆիլ՝ ցածր սպասվող տոտալով ({lam_h + lam_a:.2f} գոլ)։"},
    ]
    balanced = [c for c in candidates if 1.32 <= c["odd"] <= 2.30]
    best = max(balanced or candidates, key=lambda c: c["prob"])
    verdict = {
        "code": best["code"], "pick": best["market"],
        "prob_pct": round(best["prob"] * 100, 1), "fair_odd": best["odd"],
        "reason": best["reason"],
        "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {best['odd']} գործակից։",
    }

    ev_markets = [
        {"code": best["code"], "label": f"★ {best['market']}", "fair_odd": best["odd"], "prob": round(best["prob"], 4)},
        {"code": "1", "label": "1 (Տանտեր)", "fair_odd": _to_fair_odd(p1), "prob": round(p1, 4)},
        {"code": "X", "label": "X (Ոչ-ոքի)", "fair_odd": _to_fair_odd(px), "prob": round(px, 4)},
        {"code": "2", "label": "2 (Հյուր)", "fair_odd": _to_fair_odd(p2), "prob": round(p2, 4)},
        {"code": "O2.5", "label": "Տոտալ Over 2.5", "fair_odd": _to_fair_odd(p_o25), "prob": round(p_o25, 4)},
        {"code": "U2.5", "label": "Տոտալ Under 2.5", "fair_odd": _to_fair_odd(p_u25), "prob": round(p_u25, 4)},
        {"code": "COR_O", "label": f"Անկյուն. Over {main_cor['line']}", "fair_odd": main_cor["odd_over"], "prob": main_cor["p_over"]},
        {"code": "COR_U", "label": f"Անկյուն. Under {main_cor['line']}", "fair_odd": main_cor["odd_under"], "prob": main_cor["p_under"]},
        {"code": "CRD_O", "label": f"Քարտեր Over {main_crd['line']}", "fair_odd": main_crd["odd_over"], "prob": main_crd["p_over"]},
        {"code": "CRD_U", "label": f"Քարտեր Under {main_crd['line']}", "fair_odd": main_crd["odd_under"], "prob": main_crd["p_under"]},
    ]

    return {
        "lam_h": round(lam_h, 2), "lam_a": round(lam_a, 2), "exp_total": round(lam_h + lam_a, 2),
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
        "cards": {"exp_h": round(y_h, 1), "exp_a": round(y_a, 1), "exp_total": y_tot, "main": main_crd, "ladder": cards_ladder, "real": bool(em.get("cards_real"))},
        "verdict": verdict, "ev_markets": ev_markets,
    }


def calc_nba(m: MatchRecord, w: Dict[str, float]) -> Dict[str, Any]:
    pace = (m.home_pace + m.away_pace) / 2.0
    rh = m.home_rest * w["nba_b2b_penalty"] if m.home_rest < 0 else m.home_rest * 0.8
    ra = m.away_rest * w["nba_b2b_penalty"] if m.away_rest < 0 else m.away_rest * 0.8
    mu_h = (m.home_ortg + (m.away_drtg - 114.0) + w["nba_home_pts"] + m.home_lineup + rh) * (pace / 100.0)
    mu_a = (m.away_ortg + (m.home_drtg - 114.0) + m.away_lineup + ra) * (pace / 100.0)
    diff, tot = mu_h - mu_a, mu_h + mu_a
    p1 = _norm_cdf(diff / w["nba_margin_sigma"])
    p2 = 1.0 - p1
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

    if abs(diff) >= 5.5:
        fav = m.home_team if diff > 0 else m.away_team
        fav_p = p1 if diff > 0 else p2
        fav_code = "1" if diff > 0 else "2"
        safe_sp = round((-diff + (3.0 if diff > 0 else -3.0)) * 2) / 2
        p_safe = _norm_cdf((diff + safe_sp) / w["nba_margin_sigma"]) if diff > 0 else (1.0 - _norm_cdf((diff + safe_sp) / w["nba_margin_sigma"]))
        verdict = {
            "code": fav_code, "pick": f"{fav} Հաղթանակ (Moneyline)",
            "prob_pct": round(fav_p * 100, 1), "fair_odd": _to_fair_odd(fav_p),
            "reason": f"Մոդելը գնահատում է {abs(diff):.1f} միավորի մաքուր առավելություն (ORtg/DRtg և հանգստի հաշվառմամբ)։ Ավելի ապահով ֆորա՝ {safe_sp:+.1f} ({round(p_safe*100,1)}%)։",
            "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {_to_fair_odd(fav_p)} գործակից։",
        }
    else:
        tot_side = "Over" if pace >= 100.5 else "Under"
        safe_t = main_tot - 3.0 if tot_side == "Over" else main_tot + 3.0
        p_t = (1.0 - _norm_cdf((safe_t - tot) / w["nba_total_sigma"])) if tot_side == "Over" else _norm_cdf((safe_t - tot) / w["nba_total_sigma"])
        verdict = {
            "code": f"NBA_{tot_side[0]}_{safe_t}", "pick": f"Հավասար խաղ • Տոտալ {tot_side} {safe_t}",
            "prob_pct": round(p_t * 100, 1), "fair_odd": _to_fair_odd(p_t),
            "reason": f"Թիմերը մոտ են ուժերով (տարբերությունը՝ {abs(diff):.1f} մվ), ուստի առավել օբյեկտիվ է խաղալ տեմպի (Pace {pace:.1f}) և սպասվող {tot:.1f} տոտալի վրա։",
            "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {_to_fair_odd(p_t)} գործակից։",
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


def _auto_settle_bets_for_match(db: Session, match_id: str, sh: int, sa: int):
    open_bets = db.query(BetRecord).filter(BetRecord.match_id == match_id, BetRecord.status == "open").all()
    for b in open_bets:
        code = (b.pick_code or "").upper()
        won: Optional[bool] = None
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
        elif code == "O2.5":
            won = (sh + sa) > 2.5
        elif code == "U2.5":
            won = (sh + sa) < 2.5
        elif code.startswith("NBA_O_"):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                won = (sh + sa) > ln
        elif code.startswith("NBA_U_"):
            ln = _safe_float(code.split("_")[-1])
            if ln is not None:
                won = (sh + sa) < ln
        if won is not None:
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
        m.home_npxg = round(max(0.4, m.home_npxg + 0.08 * (0.75 * mh + 0.25 * sh - pr["lam_h"])), 2)
        m.away_npxg = round(max(0.4, m.away_npxg + 0.08 * (0.75 * ma + 0.25 * sa - pr["lam_a"])), 2)
        vt = "Սիստեմատիկ շեղում — շտկվեց" if rps > 0.22 else "Ճշգրիտ կալիբրացիա"
        adj = "Թիմերի npxG վարկանիշներն ավտոմատ թարմացվեցին։"
        ps, act = f"1X2: {pr['odd1']}/{pr['oddx']}/{pr['odd2']}", f"{sh}-{sa}"
    else:
        pr = calc_nba(m, wd)
        y1 = float(sh > sa)
        brier = rps = (pr["p1"] - y1) ** 2
        ll = -math.log(max(0.01, pr["p1"] if y1 else pr["p2"]))
        margin_err = (sh - sa) - pr["exp_diff"]
        if abs(margin_err) > 10.0:
            old_h = w.nba_home_pts
            w.nba_home_pts = round(max(1.2, min(4.2, old_h + max(-0.15, min(0.15, margin_err * 0.01)))), 2)
            vt, adj = "Սիստեմատիկ շեղում — շտկվեց", f"NBA տնային գործոնը՝ {old_h:.2f} → {w.nba_home_pts:.2f} pts։"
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
# 3. BULLETPROOF DATA LAYER (ESPN SINGLE-DATE + STANDINGS + FDATA + UNDERSTAT + NBA)
# =============================================================================
def _shot_xg_proxy(goals: float, shots: Optional[float], sot: Optional[float]) -> float:
    if shots is not None and sot is not None:
        shot_est = 0.30 * sot + 0.045 * max(0.0, shots - sot)
        return 0.55 * goals + 0.45 * shot_est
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


async def _fetch_fdata_csvs(client: httpx.AsyncClient, seasons: List[str]) -> Tuple[str, Dict[str, List[Dict[str, str]]], str]:
    last_diag = "none"
    for sc in seasons:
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
        last_diag = f"{sc}:{'/'.join(codes)}"
        if parsed:
            return f"20{sc[:2]}/20{sc[2:]}", parsed, f"OK({sc})"
    return "—", {}, last_diag


def _build_fdata_team_stats(csv_by_league: Dict[str, List[Dict[str, str]]]) -> Dict[str, Dict[str, Any]]:
    acc: Dict[str, Dict[str, Any]] = {}
    for lcode, rows in csv_by_league.items():
        avg_g = FDATA_LEAGUES[lcode]["avg_goals"]
        for r in rows:
            hg, ag = _safe_float(r.get("FTHG")), _safe_float(r.get("FTAG"))
            if hg is None or ag is None:
                continue
            hs, as_ = _safe_float(r.get("HS")), _safe_float(r.get("AS"))
            hst, ast = _safe_float(r.get("HST")), _safe_float(r.get("AST"))
            hc, ac = _safe_float(r.get("HC")), _safe_float(r.get("AC"))
            hy, ay = _safe_float(r.get("HY")), _safe_float(r.get("AY"))
            hr, ar = _safe_float(r.get("HR")) or 0.0, _safe_float(r.get("AR")) or 0.0
            h_xg, a_xg = _shot_xg_proxy(hg, hs, hst), _shot_xg_proxy(ag, as_, ast)
            for tname, gf, ga, xgf, xga, st, cf, ca, yf, ya in [
                (r["HomeTeam"], hg, ag, h_xg, a_xg, hst, hc, ac, (hy or 0.0) + hr, (ay or 0.0) + ar),
                (r["AwayTeam"], ag, hg, a_xg, h_xg, ast, ac, hc, (ay or 0.0) + ar, (hy or 0.0) + hr),
            ]:
                key = norm_team(tname)
                rec = acc.setdefault(key, {"n": 0, "gf": 0.0, "ga": 0.0, "xgf": 0.0, "xga": 0.0, "sot": 0.0, "cf": 0.0, "ca": 0.0, "cn": 0, "yf": 0.0, "ya": 0.0, "yn": 0, "avg_g": avg_g})
                rec["n"] += 1
                rec["gf"] += gf
                rec["ga"] += ga
                rec["xgf"] += xgf
                rec["xga"] += xga
                rec["sot"] += (st or 0.0)
                if cf is not None and ca is not None:
                    rec["cf"] += cf
                    rec["ca"] += ca
                    rec["cn"] += 1
                if hy is not None and ay is not None:
                    rec["yf"] += yf
                    rec["ya"] += ya
                    rec["yn"] += 1
    out: Dict[str, Dict[str, Any]] = {}
    for key, v in acc.items():
        n, avg_g = v["n"], v["avg_g"]
        out[key] = {
            "n": n,
            "att": round((v["xgf"] + 3.5 * avg_g) / (n + 3.5), 2),
            "dfn": round((v["xga"] + 3.5 * avg_g) / (n + 3.5), 2),
            "gf_pg": round(v["gf"] / n, 2), "ga_pg": round(v["ga"] / n, 2),
            "sot_pg": round(v["sot"] / n, 1),
            "cf_pg": round(v["cf"] / v["cn"], 2) if v["cn"] >= 3 else None,
            "ca_pg": round(v["ca"] / v["cn"], 2) if v["cn"] >= 3 else None,
            "yf_pg": round(v["yf"] / v["yn"], 2) if v["yn"] >= 3 else None,
            "ya_pg": round(v["ya"] / v["yn"], 2) if v["yn"] >= 3 else None,
        }
    return out


def run_walkforward_backtest(csv_by_league: Dict[str, List[Dict[str, str]]], wd: Dict[str, float]) -> Dict[str, Any]:
    total_m = ev_bets = 0
    m_rps_sum = p_rps_sum = clv_sum = ev_profit = 0.0
    by_league_out = []

    for lcode, rows in csv_by_league.items():
        meta = FDATA_LEAGUES[lcode]
        avg_g = meta["avg_goals"]
        team_hist: Dict[str, List[Tuple[float, float]]] = {}
        lg_m = lg_ev_bets = 0
        lg_mrps = lg_prps = lg_clv = lg_profit = 0.0

        for r in rows:
            hg, ag = _safe_float(r.get("FTHG")), _safe_float(r.get("FTAG"))
            psh = _safe_float(r.get("PSH") or r.get("B365H"))
            psd = _safe_float(r.get("PSD") or r.get("B365D"))
            psa = _safe_float(r.get("PSA") or r.get("B365A"))
            if hg is None or ag is None:
                continue
            ht, at = norm_team(r["HomeTeam"]), norm_team(r["AwayTeam"])
            hs, as_ = _safe_float(r.get("HS")), _safe_float(r.get("AS"))
            hst, ast = _safe_float(r.get("HST")), _safe_float(r.get("AST"))
            h_xg, a_xg = _shot_xg_proxy(hg, hs, hst), _shot_xg_proxy(ag, as_, ast)

            h_past, a_past = team_hist.get(ht, []), team_hist.get(at, [])
            if len(h_past) >= 4 and len(a_past) >= 4 and psh and psd and psa and psh > 1.01 and psd > 1.01 and psa > 1.01:
                ha = (sum(x[0] for x in h_past[-10:]) + 3.5 * avg_g) / (min(len(h_past), 10) + 3.5)
                hd = (sum(x[1] for x in h_past[-10:]) + 3.5 * avg_g) / (min(len(h_past), 10) + 3.5)
                aa = (sum(x[0] for x in a_past[-10:]) + 3.5 * avg_g) / (min(len(a_past), 10) + 3.5)
                ad = (sum(x[1] for x in a_past[-10:]) + 3.5 * avg_g) / (min(len(a_past), 10) + 3.5)

                lam_h = max(0.20, avg_g * (ha / avg_g) * (ad / avg_g) * wd["football_home_adv"])
                lam_a = max(0.20, avg_g * (aa / avg_g) * (hd / avg_g))
                mat = _build_matrix(lam_h, lam_a, wd["dixon_coles_rho"], 7)
                p1 = sum(mat[i][j] for i in range(8) for j in range(8) if i > j)
                px = sum(mat[i][j] for i in range(8) for j in range(8) if i == j)
                p2 = sum(mat[i][j] for i in range(8) for j in range(8) if i < j)

                y1, yx, y2 = float(hg > ag), float(hg == ag), float(hg < ag)
                m_rps = 0.5 * ((p1 - y1) ** 2 + (p1 + px - y1 - yx) ** 2)
                inv = (1.0 / psh) + (1.0 / psd) + (1.0 / psa)
                q1, qx, q2 = (1.0 / psh) / inv, (1.0 / psd) / inv, (1.0 / psa) / inv
                p_rps = 0.5 * ((q1 - y1) ** 2 + (q1 + qx - y1 - yx) ** 2)

                edges = [(p1 * psh - 1.0, psh, y1, (p1 / q1 - 1.0) * 100.0), (px * psd - 1.0, psd, yx, (px / qx - 1.0) * 100.0), (p2 * psa - 1.0, psa, y2, (p2 / q2 - 1.0) * 100.0)]
                best_edge, best_odd, best_won, best_clv = max(edges, key=lambda t: t[0])
                lg_clv += best_clv
                if best_edge >= 0.04 and best_odd <= 4.5:
                    lg_ev_bets += 1
                    lg_profit += (best_odd - 1.0) if best_won else -1.0

                lg_m += 1
                lg_mrps += m_rps
                lg_prps += p_rps

            team_hist.setdefault(ht, []).append((h_xg, a_xg))
            team_hist.setdefault(at, []).append((a_xg, h_xg))

        if lg_m > 0:
            total_m += lg_m
            m_rps_sum += lg_mrps
            p_rps_sum += lg_prps
            clv_sum += lg_clv
            ev_bets += lg_ev_bets
            ev_profit += lg_profit
            by_league_out.append({
                "league": meta["code"], "name": meta["name"], "matches": lg_m,
                "model_rps": round(lg_mrps / lg_m, 4), "pinnacle_rps": round(lg_prps / lg_m, 4),
                "ev_bets": lg_ev_bets, "ev_roi_pct": round((lg_profit / lg_ev_bets) * 100.0, 1) if lg_ev_bets else 0.0,
            })

    return {
        "total_matches": total_m,
        "model_rps": round(m_rps_sum / total_m, 4) if total_m else 0.0,
        "pinnacle_rps": round(p_rps_sum / total_m, 4) if total_m else 0.0,
        "avg_clv_pct": round(clv_sum / total_m, 2) if total_m else 0.0,
        "ev_bets": ev_bets,
        "ev_roi_pct": round((ev_profit / ev_bets) * 100.0, 1) if ev_bets else 0.0,
        "by_league": by_league_out,
    }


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
                att = round((gf + 3.0 * avg_g) / (gp + 3.0), 2)
                dfn = round((ga + 3.0 * avg_g) / (gp + 3.0), 2)
                out[norm_team(tname)] = {"n": int(gp), "att": att, "dfn": dfn, "gf_pg": round(gf / gp, 2), "ga_pg": round(ga / gp, 2)}
    return out


async def _fetch_espn_league(client: httpx.AsyncClient, meta: Dict[str, Any], today: date):
    slug = meta["slug"]
    sb_url = f"https://site.api.espn.com/apis/site/v2/sports/soccer/{slug}/scoreboard"
    st_url = f"https://site.api.espn.com/apis/v2/sports/soccer/{slug}/standings"
    # Single-date queries (ESPN deprecated YYYYMMDD-YYYYMMDD range syntax!) + default scoreboard + standings
    day_strs = [(today + timedelta(days=d)).strftime("%Y%m%d") for d in (-1, 0, 1, 2, 3, 4)]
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


async def sync_live_apis(run_backtest: bool = False) -> str:
    global FDATA_TEAM_STATS, UNDERSTAT_STATS
    db = SessionLocal()
    nba_n = fb_n = auto_settled = espn_ok = 0
    today = date.today()
    start_yr, seasons = _current_season_codes(today)

    try:
        db.query(MatchRecord).filter(MatchRecord.id.like("demo-%")).delete(synchronize_session=False)
        async with httpx.AsyncClient(headers=BROWSER_HEADERS, follow_redirects=True) as client:
            tasks = [
                _fetch_nba(client, today),
                _fetch_fdata_csvs(client, seasons),
                _fetch_understat_all(client, start_yr),
            ] + [_fetch_espn_league(client, lg, today) for lg in ESPN_LEAGUES]
            results = await asyncio.gather(*tasks)

        nba_st, nba_up, nba_hi, nba_inj = results[0]
        fdata_season, fdata_csvs, fdata_diag = results[1]
        understat_data = results[2]
        espn_results = results[3:]

        SYNC_META["nba_http"] = nba_st
        SYNC_META["fdata_diag"] = fdata_diag
        if understat_data:
            UNDERSTAT_STATS = understat_data
            SYNC_META["understat_teams"] = len(UNDERSTAT_STATS)

        if fdata_csvs:
            FDATA_TEAM_STATS = _build_fdata_team_stats(fdata_csvs)
            SYNC_META["fdata_teams"] = len(FDATA_TEAM_STATS)
            SYNC_META["fdata_season"] = fdata_season
            has_bt = db.query(BacktestRun).first() is not None
            if run_backtest or not has_bt:
                w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
                bt = run_walkforward_backtest(fdata_csvs, w_dict(w))
                if bt["total_matches"] > 0:
                    db.add(BacktestRun(
                        season_label=fdata_season, total_matches=bt["total_matches"],
                        model_rps=bt["model_rps"], pinnacle_rps=bt["pinnacle_rps"],
                        avg_clv_pct=bt["avg_clv_pct"], ev_bets=bt["ev_bets"],
                        ev_roi_pct=bt["ev_roi_pct"], by_league=bt["by_league"],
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

        def _nba_prof(tid: int, gd: date):
            hl = sorted(nba_hist.get(tid, []), key=lambda x: x["d"], reverse=True)[:10]
            if not hl:
                return 115.0, 114.0, 99.5, 0.0, 0, "բազային միջին"
            pf = sum(x["pf"] for x in hl) / len(hl)
            pa = sum(x["pa"] for x in hl) / len(hl)
            pace = max(94.0, min(106.0, 99.5 * ((pf + pa) / 228.0)))
            ortg, drtg = round(pf / (pace / 100.0), 1), round(pa / (pace / 100.0), 1)
            rd = (gd - date.fromisoformat(hl[0]["d"])).days
            rf = -1.0 if rd <= 1 else (0.4 if rd >= 3 else 0.0)
            rtxt = "Back-to-Back" if rd <= 1 else f"{max(0, rd - 1)} օր հանգիստ"
            return ortg, drtg, round(pace, 1), rf, len(hl), f"{len(hl)} խաղ՝ {pf:.1f}/{pa:.1f} մվ ({rtxt})"

        for g in [x for x in nba_up if x.get("status") != "Final"][:20]:
            gd = date.fromisoformat((g.get("date") or today.isoformat())[:10])
            ht, at = g["home_team"], g["visitor_team"]
            ho, hd, hp, hr, hn, htxt = _nba_prof(ht["id"], gd)
            ao, ad, ap, ar, an, atxt = _nba_prof(at["id"], gd)
            ko = format_yerevan_time(g.get("datetime") or g.get("status", ""))
            players_payload = (
                [{"team": ht["full_name"], "side": "home", **x} for x in inj_by_team.get(ht["id"], [])[:5]]
                + [{"team": at["full_name"], "side": "away", **x} for x in inj_by_team.get(at["id"], [])[:5]]
            )
            badge = f"🟢 100% իրական տվյալ ({min(hn, an)}+ խաղ)" if min(hn, an) >= 3 else "🟡 Սահմանափակ պատմություն"
            notes = [
                badge,
                f"{ht['full_name']} (Տ / Պ1)՝ {htxt} • ORtg {ho} / DRtg {hd}",
                f"{at['full_name']} (Հ / Պ2)՝ {atxt} • ORtg {ao} / DRtg {ad}",
            ]
            mid = f"nba_{g['id']}"
            ex = db.query(MatchRecord).filter(MatchRecord.id == mid).first()
            if ex and not ex.settled:
                ex.kickoff_time, ex.home_team, ex.away_team = ko, f"{ht['full_name']} (Տ)", f"{at['full_name']} (Հ)"
                ex.home_ortg, ex.home_drtg, ex.home_pace, ex.home_rest = ho, hd, hp, hr
                ex.away_ortg, ex.away_drtg, ex.away_pace, ex.away_rest = ao, ad, ap, ar
                ex.league_label, ex.notes, ex.players = "NBA • Իրական վիճակագրություն", notes, players_payload
                nba_n += 1
            elif not ex:
                db.add(MatchRecord(
                    id=mid, external_id=mid, sport="nba", league="NBA",
                    league_label="NBA • Իրական վիճակագրություն", kickoff_time=ko,
                    home_team=f"{ht['full_name']} (Տ)", away_team=f"{at['full_name']} (Հ)",
                    home_ortg=ho, home_drtg=hd, home_pace=hp, home_rest=hr,
                    away_ortg=ao, away_drtg=ad, away_pace=ap, away_rest=ar,
                    notes=notes, players=players_payload,
                ))
                nba_n += 1

        # --- 2. FOOTBALL SYNC (ESPN ALL-8 + STANDINGS + UNDERSTAT + FDATA) ---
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
                        auto_settled += 1

        SYNC_META["espn_diag"] = espn_diags[0] if espn_diags else "—"

        for meta, ok, diag, evs, st_map in espn_results:
            avg_g, avg_c, avg_y = meta["avg_goals"], meta["avg_corners"], meta["avg_cards"]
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
                    if us:
                        att, dfn = us["npxg"], us["npxga"]
                        if fd:
                            att, dfn = round(0.65 * att + 0.35 * fd["att"], 2), round(0.65 * dfn + 0.35 * fd["dfn"], 2)
                        return att, dfn, us["n"], "understat", f"Understat NPxG {us['npxg']}/{us['npxga']} • PPDA {us['ppda']}{f_part}"
                    if fd:
                        return fd["att"], fd["dfn"], fd["n"], "shots", f"{fd['n']} խաղ՝ գոլ {fd['gf_pg']}/{fd['ga_pg']} • SoT {fd['sot_pg']}{f_part}"
                    if es:
                        return es["att"], es["dfn"], es["n"], "espn", f"{es['n']} խաղ (ESPN)՝ գոլ {es['gf_pg']}/{es['ga_pg']}{f_part}"
                    return avg_g, avg_g, 0, "base", f"լիգայի միջին բազա{f_part}"

                ha, hd, hn, hsrc, htxt = _fb_prof(hk, h_form)
                aa, ad, an, asrc, atxt = _fb_prof(ak, a_form)

                hfd, afd = FDATA_TEAM_STATS.get(hk) or {}, FDATA_TEAM_STATS.get(ak) or {}
                c_real = (hfd.get("cf_pg") is not None) and (afd.get("cf_pg") is not None)
                y_real = (hfd.get("yf_pg") is not None) and (afd.get("yf_pg") is not None)
                exp_ch = round(0.55 * (hfd.get("cf_pg") or avg_c * 0.54) + 0.45 * (afd.get("ca_pg") or avg_c * 0.54), 2)
                exp_ca = round(0.55 * (afd.get("cf_pg") or avg_c * 0.46) + 0.45 * (hfd.get("ca_pg") or avg_c * 0.46), 2)
                exp_yh = round(0.55 * (hfd.get("yf_pg") or avg_y * 0.48) + 0.45 * (afd.get("ya_pg") or avg_y * 0.48), 2)
                exp_ya = round(0.55 * (afd.get("yf_pg") or avg_y * 0.52) + 0.45 * (hfd.get("ya_pg") or avg_y * 0.52), 2)
                extra_m = {
                    "exp_corners_h": exp_ch, "exp_corners_a": exp_ca, "corners_real": c_real,
                    "exp_cards_h": exp_yh, "exp_cards_a": exp_ya, "cards_real": y_real,
                }

                ko = format_yerevan_time(ev.get("date", ""))
                odds_note = None
                odds_list = comp.get("odds") or []
                if odds_list and isinstance(odds_list[0], dict):
                    det, ou = odds_list[0].get("details"), odds_list[0].get("overUnder")
                    if det or ou:
                        odds_note = f"Շուկայի կողմնորոշիչ (ESPN)՝ {det or ''}{f' • O/U {ou}' if ou else ''}"

                if "understat" in (hsrc, asrc):
                    badge = "🟢 Understat NPxG + Shots + Անկյուն/Քարտ"
                elif min(hn, an) >= 3:
                    badge = f"🟢 Իրական տվյալ ({min(hn, an)}+ խաղ • ESPN + Անկյուն/Քարտ)"
                elif min(hn, an) >= 1:
                    badge = f"🟢 ESPN մրցաշրջանի բազա ({min(hn, an)}+ խաղ)"
                else:
                    badge = "🟡 Լիգայի միջին բազա (ESPN)"

                notes = [badge, f"{h_name} (Տ)՝ {htxt}", f"{a_name} (Հ)՝ {atxt}"]
                if odds_note:
                    notes.append(odds_note)

                mid = f"espn_{ev.get('id')}"
                ex = db.query(MatchRecord).filter(MatchRecord.id == mid).first()
                if ex and not ex.settled:
                    ex.kickoff_time, ex.home_team, ex.away_team = ko, f"{h_name} (Տ)", f"{a_name} (Հ)"
                    ex.league, ex.league_label = meta["code"], meta["name"]
                    ex.league_avg_goals, ex.home_npxg, ex.home_xga, ex.away_npxg, ex.away_xga = avg_g, ha, hd, aa, ad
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

        db.commit()
        SYNC_META["espn_ok"] = espn_ok
        SYNC_META["last_sync"] = datetime.now(YEREVAN_TZ).strftime("%d.%m • %H:%M YVN")
        SYNC_META["auto_settled"] += auto_settled
        invalidate_cache()
    finally:
        db.close()
    return f"Ֆուտբոլ (ESPN {espn_ok}/{len(ESPN_LEAGUES)}): {fb_n} • NBA: {nba_n} • Ավտո-ավարտված: {auto_settled}"


# =============================================================================
# 4. FASTAPI APP, BET TRACKER API & PRO QUANT TERMINAL UI (v7.0)
# =============================================================================
app = FastAPI(title="FairLine Pro v7.0 Quant Edition", version="7.0.0")
scheduler = AsyncIOScheduler()


@app.on_event("startup")
async def startup():
    Base.metadata.create_all(bind=engine)
    try:
        with engine.begin() as conn:
            conn.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS extra_metrics JSON"))
    except Exception:
        pass
    db = SessionLocal()
    try:
        w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
        if not w:
            db.add(ModelWeights(id=1, version=7.0))
        elif w.version < 7.0:
            w.version = 7.0
        db.commit()
    finally:
        db.close()
    scheduler.add_job(sync_live_apis, "interval", minutes=15, id="auto_sync_15m", replace_existing=True)
    scheduler.start()
    asyncio.create_task(sync_live_apis())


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
    out = []
    for m in rows:
        fair = calc_football(m, w) if m.sport == "football" else calc_nba(m, w)
        out.append({
            "id": m.id, "sport": m.sport, "league": m.league, "league_label": m.league_label,
            "kickoff_time": m.kickoff_time, "home_team": m.home_team, "away_team": m.away_team,
            "notes": m.notes or [], "players": m.players or [], "fair": fair,
        })
    payload = {"matches": out, "weights": w, "sync_meta": SYNC_META}
    CACHE["matches_payload"] = payload
    CACHE["matches_ts"] = now
    return payload


@app.get("/api/bets")
def list_bets(db: Session = Depends(get_db)):
    rows = db.query(BetRecord).order_by(BetRecord.id.desc()).limit(150).all()
    settled = [b for b in rows if b.status in ("won", "lost")]
    staked = sum(b.stake for b in settled)
    profit = sum(b.profit for b in settled)
    wins = sum(1 for b in settled if b.status == "won")
    summary = {
        "total": len(rows), "open": sum(1 for b in rows if b.status == "open"),
        "settled": len(settled), "win_rate": round((wins / len(settled)) * 100.0, 1) if settled else 0.0,
        "profit": round(profit, 2), "roi_pct": round((profit / staked) * 100.0, 1) if staked > 0 else 0.0,
        "avg_ev": round(sum(b.ev_pct for b in rows) / len(rows), 1) if rows else 0.0,
    }
    return {
        "summary": summary,
        "bets": [{
            "id": b.id, "match_id": b.match_id, "sport": b.sport, "league": b.league,
            "match_label": b.match_label, "market_label": b.market_label,
            "fair_odd": b.fair_odd, "book_odd": b.book_odd, "ev_pct": b.ev_pct,
            "stake": b.stake, "status": b.status, "profit": b.profit,
            "date": b.created_at.strftime("%d.%m %H:%M") if b.created_at else "",
        } for b in rows],
    }


@app.post("/api/bets")
def create_bet(req: BetCreateReq, db: Session = Depends(get_db)):
    if req.book_odd <= 1.01 or req.stake <= 0:
        raise HTTPException(status_code=400, detail="Սխալ գործակից կամ գումար")
    ev_pct = round(((1.0 / max(1.01, req.fair_odd)) * req.book_odd - 1.0) * 100.0, 1)
    b = BetRecord(
        match_id=req.match_id, sport=req.sport, league=req.league,
        match_label=req.match_label, market_label=req.market_label,
        pick_code=req.pick_code, fair_odd=round(req.fair_odd, 2),
        book_odd=round(req.book_odd, 2), ev_pct=ev_pct, stake=round(req.stake, 2),
    )
    db.add(b)
    db.commit()
    return {"ok": True, "id": b.id, "ev_pct": ev_pct}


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
        }
    return {
        "weights": w_dict(w), "sync_meta": SYNC_META, "backtest": bt_data,
        "audit": {"overall": _agg(logs) if logs else None, "by_league": [{"league": k, **_agg(v)} for k, v in sorted(by_lg.items())]},
        "logs": [{"match_label": l.match_label, "pred_summary": l.pred_summary, "actual_summary": l.actual_summary, "rps_score": l.rps_score, "brier_score": l.brier_score, "verdict_text": l.verdict_text, "adjustments": l.adjustments} for l in logs],
    }


@app.post("/api/backtest-now")
async def backtest_now():
    return {"ok": True, "summary": await sync_live_apis(run_backtest=True)}


EMBEDDED_HTML = """<!DOCTYPE html>
<html lang="hy" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>FairLine Pro v7.0 — Quant Sports Terminal</title>
  <script src="https://cdn.tailwindcss.com/3.4.17"></script>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&display=swap" rel="stylesheet" />
  <style>
    body { background: radial-gradient(circle at 20% 0%, #0d182d 0%, #050811 55%); color: #e5e7eb; font-family: 'Inter', system-ui, sans-serif; }
    .tabular-nums { font-variant-numeric: tabular-nums; }
    .glass { background: linear-gradient(180deg, rgba(19,28,46,0.94) 0%, rgba(11,17,30,0.96) 100%); border: 1px solid rgba(56,189,248,0.14); box-shadow: 0 10px 30px rgba(0,0,0,0.35); }
    .verdict-box { background: linear-gradient(135deg, rgba(16,185,129,0.14) 0%, rgba(6,182,212,0.10) 100%); border: 1px solid rgba(16,185,129,0.40); }
    .ev-bar { background: linear-gradient(135deg, rgba(15,23,42,0.95) 0%, rgba(17,24,39,0.95) 100%); border: 1px solid rgba(56,189,248,0.22); }
    .pill-active { background: linear-gradient(135deg, #06b6d4 0%, #10b981 100%); color: #020617; font-weight: 800; }
  </style>
</head>
<body class="min-h-screen antialiased pb-10">
  <div id="login-screen" class="min-h-screen flex items-center justify-center p-4">
    <div class="glass w-full max-w-sm rounded-3xl p-6 space-y-5">
      <div>
        <span class="px-2.5 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 border border-emerald-500/30 text-[10px] font-bold tracking-wide">v7.0 • QUANT EDITION</span>
        <h1 class="text-2xl font-black text-white mt-2 tracking-tight">FairLine Pro</h1>
        <p class="text-xs text-slate-400 mt-1">ESPN All-8 • Անկյուն/Քարտ • Understat xG • +EV/Kelly • Backtest</p>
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
            <h1 class="text-lg sm:text-xl font-black text-white tracking-tight">FairLine Pro <span class="text-cyan-400">v7</span></h1>
            <span class="px-2 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 text-[10px] font-bold flex items-center gap-1">
              <span class="w-1.5 h-1.5 rounded-full bg-emerald-400 animate-pulse"></span> 15ր ԱՎՏՈ
            </span>
          </div>
          <p id="sync-status" class="text-[11px] text-slate-400 mt-0.5 tabular-nums"></p>
        </div>
        <div class="flex flex-wrap gap-1.5">
          <button onclick="switchMain('matches')" id="nav-matches" class="px-3 py-1.5 rounded-xl pill-active text-xs">Խաղեր</button>
          <button onclick="switchMain('bets')" id="nav-bets" class="px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-semibold">Մատյան</button>
          <button onclick="switchMain('backtest')" id="nav-backtest" class="px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-semibold">Backtest</button>
          <button onclick="switchMain('audit')" id="nav-audit" class="px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-semibold">Աուդիտ</button>
        </div>
      </div>

      <div id="kpi-strip" class="grid grid-cols-4 gap-2 text-center tabular-nums text-[11px]">
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[10px]">Ֆուտբոլ</div><div id="kpi-fb" class="text-sm font-extrabold text-cyan-300">0</div></div>
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[10px]">NBA</div><div id="kpi-nba" class="text-sm font-extrabold text-amber-300">0</div></div>
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[10px]">Բաց խաղադր.</div><div id="kpi-open" class="text-sm font-extrabold text-white">0</div></div>
        <div class="p-2 rounded-xl bg-slate-950/70 border border-slate-800"><div class="text-slate-400 text-[10px]">Իմ ROI</div><div id="kpi-roi" class="text-sm font-extrabold text-emerald-300">0%</div></div>
      </div>
    </header>

    <div id="filter-bar" class="space-y-2">
      <div class="flex flex-wrap items-center gap-1.5">
        <button data-sport="all" class="sport-btn px-3 py-1.5 rounded-xl pill-active text-xs">Բոլորը</button>
        <button data-sport="football" class="sport-btn px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-medium">Ֆուտբոլ</button>
        <button data-sport="nba" class="sport-btn px-3 py-1.5 rounded-xl bg-slate-900 text-slate-300 text-xs font-medium">NBA</button>
        <input id="team-search" type="text" placeholder="Որոնել թիմ (օր. Inter)..." oninput="renderMatches()"
          class="flex-1 min-w-[140px] px-3 py-1.5 rounded-xl bg-slate-900/90 border border-slate-800 text-xs text-white placeholder-slate-500 focus:outline-none focus:border-cyan-400" />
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
    let subTabs = {};
    let evState = {};
    const FB_LEAGUES = ['ALL','UCL','UEL','UECL','EPL','LaLiga','SerieA','Bundesliga','Ligue1'];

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
      document.getElementById('kpi-fb').textContent = fbCnt;
      document.getElementById('kpi-nba').textContent = nbaCnt;
      document.getElementById('kpi-open').textContent = bData.summary?.open ?? 0;
      const roi = bData.summary?.roi_pct ?? 0;
      const roiEl = document.getElementById('kpi-roi');
      roiEl.textContent = `${roi > 0 ? '+' : ''}${roi}%`;
      roiEl.className = `text-sm font-extrabold ${roi >= 0 ? 'text-emerald-300' : 'text-rose-400'}`;
      document.getElementById('sync-status').textContent =
        `Թարմացում՝ ${sm.last_sync || '—'} • ESPN ${sm.espn_ok || 0}/${sm.espn_total || 8} (${sm.espn_diag || '—'}) • Բազա ${sm.fdata_teams || 0} (${sm.fdata_diag || '—'}) • NBA ${sm.nba_http}`;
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
      if (ev > 0) {
        out.innerHTML = `<span class="text-emerald-300 font-bold">🟢 +${ev.toFixed(1)}% EV • ԱՐԺԵ ԽԱՂԱԼ</span> <span class="text-slate-300">• Խորհուրդ՝ բանկի <b class="text-white">${qKelly.toFixed(1)}%</b></span>`;
      } else {
        out.innerHTML = `<span class="text-rose-400 font-bold">🔴 ${ev.toFixed(1)}% EV • ԲԱՑ ԹՈՂ</span> <span class="text-slate-400">(Fair-ից ցածր է)</span>`;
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
      if (q) list = list.filter(m => (m.home_team + ' ' + m.away_team + ' ' + m.league_label).toLowerCase().includes(q));

      if (!list.length) {
        box.innerHTML = '<div class="glass rounded-2xl p-6 text-center text-xs text-slate-400">Այս ֆիլտրով առաջիկա խաղեր չկան (համակարգը թարմացնում է ամեն 15 րոպեն մեկ)։</div>';
        return;
      }

      box.innerHTML = list.map(m => {
        const f = m.fair;
        const v = f.verdict;
        const isFb = m.sport === 'football';
        const tab = subTabs[m.id] || 'positions';
        const savedEv = evState[m.id] || { idx: '0', book: '' };

        let body = '';
        if (tab === 'positions') {
          body = isFb ? `
            <div class="space-y-2.5 tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-2">
                <div class="flex justify-between text-[11px] text-slate-400 font-semibold">
                  <span>Ելք (1X2)</span>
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
            </div>`;
        } else if (tab === 'specials' && isFb) {
          body = `
            <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5 text-xs tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1.5">
                <div class="flex justify-between items-center">
                  <span class="font-bold text-cyan-300">Անկյունայիններ (Corners)</span>
                  <span class="text-[10px] px-1.5 py-0.5 rounded bg-slate-900 text-slate-300">Սպասվող՝ ${f.corners.exp_total} (${f.corners.exp_h}/${f.corners.exp_a})</span>
                </div>
                ${f.corners.ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>O/U ${r.line}</span><span>Over <b class="text-emerald-300">${r.odd_over}</b> (${(r.p_over*100).toFixed(0)}%) | Under <b>${r.odd_under}</b></span></div>`).join('')}
              </div>
              <div class="p-3 rounded-xl bg-slate-950/75 border border-slate-800 space-y-1.5">
                <div class="flex justify-between items-center">
                  <span class="font-bold text-amber-300">Դեղին քարտեր (Cards)</span>
                  <span class="text-[10px] px-1.5 py-0.5 rounded bg-slate-900 text-slate-300">Սպասվող՝ ${f.cards.exp_total} (${f.cards.exp_h}/${f.cards.exp_a})</span>
                </div>
                ${f.cards.ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>O/U ${r.line}</span><span>Over <b class="text-amber-300">${r.odd_over}</b> (${(r.p_over*100).toFixed(0)}%) | Under <b>${r.odd_under}</b></span></div>`).join('')}
              </div>
            </div>`;
        } else if (tab === 'ladders') {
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
          <article class="glass rounded-2xl p-4 space-y-3">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div>
                <span class="text-[10px] px-2 py-0.5 rounded-md bg-cyan-500/15 text-cyan-300 font-bold">${m.league_label}</span>
                <span class="text-[11px] text-slate-400 ml-1.5 tabular-nums">${m.kickoff_time}</span>
                <h2 class="text-base font-extrabold text-white mt-1">${m.home_team} <span class="text-slate-500 font-normal">vs</span> ${m.away_team}</h2>
              </div>
              <div class="flex flex-wrap gap-1">
                <button onclick="setSub('${m.id}','positions')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='positions'?'pill-active':'bg-slate-900 text-slate-300'}">Հիմնական</button>
                ${isFb ? `<button onclick="setSub('${m.id}','specials')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='specials'?'pill-active':'bg-slate-900 text-amber-300'}">Անկյուն/Քարտ</button>` : ''}
                <button onclick="setSub('${m.id}','ladders')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='ladders'?'pill-active':'bg-slate-900 text-slate-300'}">Սանդղակ</button>
                <button onclick="setSub('${m.id}','players')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='players'?'pill-active':'bg-slate-900 text-slate-300'}">Խաղացողներ (${m.players.length})</button>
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
                <div class="text-[11px] font-bold uppercase tracking-wider text-emerald-300">Ամենաօբյեկտիվ վերջնական տարբերակ</div>
                <span class="px-2.5 py-0.5 rounded-full bg-emerald-500/20 text-emerald-200 text-xs font-bold tabular-nums">Fair ${v.fair_odd} (${v.prob_pct}%)</span>
              </div>
              <div class="text-sm font-extrabold text-white">${v.pick}</div>
              <p class="text-xs text-slate-200 leading-relaxed">${v.reason} <span class="text-cyan-300 font-semibold">${v.value_rule}</span></p>
              <div class="pt-2 border-t border-emerald-500/20 text-[11px] text-slate-300 space-y-0.5">
                ${m.notes.map(n => `<div>• ${n}</div>`).join('')}
              </div>
            </div>
          </article>`;
      }).join('');
    }

    async function loadBets() {
      const res = await fetch('/api/bets');
      const data = await res.json();
      const s = data.summary;
      const box = document.getElementById('view-bets');
      box.innerHTML = `
        <div class="glass rounded-2xl p-4 space-y-3 tabular-nums">
          <div class="text-sm font-extrabold text-white">Անձնական Խաղադրույքների Մատյան</div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-center text-xs">
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Ընդամենը / Բաց</div><div class="text-sm font-bold text-white">${s.total} / ${s.open}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Win Rate</div><div class="text-sm font-bold text-cyan-300">${s.win_rate}%</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Մաքուր շահույթ</div><div class="text-sm font-bold ${s.profit>=0?'text-emerald-300':'text-rose-400'}">${s.profit>0?'+':''}${s.profit} u</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">ROI / Միջին EV</div><div class="text-sm font-bold ${s.roi_pct>=0?'text-emerald-300':'text-rose-400'}">${s.roi_pct>0?'+':''}${s.roi_pct}% <span class="text-[10px] text-slate-400">(${s.avg_ev>0?'+':''}${s.avg_ev}%)</span></div></div>
          </div>
        </div>
        ${(data.bets || []).length ? data.bets.map(b => `
          <div class="glass rounded-xl p-3.5 text-xs space-y-2 tabular-nums">
            <div class="flex flex-wrap justify-between items-center gap-1">
              <div><span class="px-1.5 py-0.5 rounded bg-slate-800 text-cyan-300 text-[10px] font-bold">${b.league}</span> <b class="text-white ml-1">${b.match_label}</b></div>
              <span class="text-[10px] text-slate-400">${b.date}</span>
            </div>
            <div class="flex flex-wrap justify-between items-center gap-2">
              <div class="text-slate-300"><b>${b.market_label}</b> • Բուքմ. <b class="text-white">${b.book_odd}</b> (Fair ${b.fair_odd}) • EV <b class="${b.ev_pct>=0?'text-emerald-300':'text-rose-400'}">${b.ev_pct>0?'+':''}${b.ev_pct}%</b> • ${b.stake}u</div>
              ${b.status === 'open' ? `
                <div class="flex gap-1">
                  <button onclick="settleBet(${b.id},'won')" class="px-2 py-1 rounded bg-emerald-500/20 text-emerald-300 font-bold">Հաղթեց</button>
                  <button onclick="settleBet(${b.id},'lost')" class="px-2 py-1 rounded bg-rose-500/20 text-rose-300 font-bold">Պարտվեց</button>
                  <button onclick="settleBet(${b.id},'void')" class="px-2 py-1 rounded bg-slate-800 text-slate-300">Վերադ.</button>
                </div>` : `
                <span class="px-2 py-0.5 rounded-full font-bold ${b.status==='won'?'bg-emerald-500/20 text-emerald-300':(b.status==='lost'?'bg-rose-500/20 text-rose-300':'bg-slate-800 text-slate-300')}">${b.status==='won'?'+'+b.profit+'u':(b.status==='lost'?b.profit+'u':'Վերադարձ')}</span>`}
            </div>
          </div>`).join('') : '<div class="glass rounded-2xl p-6 text-center text-xs text-slate-400">Դեռ խաղադրույք չկա։ Ցանկացած խաղի քարտում մուտքագրիր գործակիցը և սեղմիր «+ Մատյան»։</div>'}`;
    }

    async function settleBet(id, status) {
      await fetch(`/api/bets/${id}/settle`, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({ status }) });
      loadBets();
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
      const ov = data.audit.overall;

      document.getElementById('view-backtest').innerHTML = bt ? `
        <div class="glass rounded-2xl p-4 space-y-3 text-xs tabular-nums">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div>
              <div class="text-sm font-extrabold text-white">Պատմական Backtest vs Pinnacle (${bt.season})</div>
              <div class="text-slate-400 text-[11px]">Walk-forward թեստ (${bt.total_matches} իրական խաղ • Top-5 լիգաներ)</div>
            </div>
            <button id="bt-run-btn" onclick="runBacktestNow()" class="px-3 py-1.5 rounded-lg bg-cyan-500/20 text-cyan-300 border border-cyan-500/30 font-bold">Թարմացնել Backtest</button>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-center">
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Մեր մոդելի RPS</div><div class="text-sm font-extrabold text-cyan-300">${bt.model_rps}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">Pinnacle RPS</div><div class="text-sm font-extrabold text-white">${bt.pinnacle_rps}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">+EV խաղադրույքներ</div><div class="text-sm font-extrabold text-white">${bt.ev_bets}</div></div>
            <div class="p-2.5 rounded-xl bg-slate-950/75 border border-slate-800"><div class="text-[10px] text-slate-400">+EV ROI</div><div class="text-sm font-extrabold ${bt.ev_roi_pct >= 0 ? 'text-emerald-300' : 'text-rose-400'}">${bt.ev_roi_pct > 0 ? '+' : ''}${bt.ev_roi_pct}%</div></div>
          </div>
          <div class="space-y-1">
            ${(bt.by_league || []).map(l => `
              <div class="flex justify-between items-center py-1.5 border-b border-slate-800/70">
                <span class="font-bold text-white">${l.name} (${l.matches})</span>
                <span class="text-slate-300">RPS <b class="text-cyan-300">${l.model_rps}</b> vs ${l.pinnacle_rps} • ROI <b class="${l.ev_roi_pct>=0?'text-emerald-300':'text-rose-400'}">${l.ev_roi_pct>0?'+':''}${l.ev_roi_pct}%</b></span>
              </div>`).join('')}
          </div>
        </div>` : `
        <div class="glass rounded-2xl p-4 text-xs flex items-center justify-between">
          <span class="text-slate-400">Պատմական Backtest-ը դեռ պատրաստվում է...</span>
          <button id="bt-run-btn" onclick="runBacktestNow()" class="px-3 py-1.5 rounded-lg pill-active">Գործարկել Backtest</button>
        </div>`;

      document.getElementById('view-audit').innerHTML = `
        <div class="glass rounded-2xl p-4 text-xs space-y-2 tabular-nums">
          <div class="text-sm font-extrabold text-white">Կենդանի Ինքնազարգացման Աուդիտ (v${data.weights.version})</div>
          <div class="text-slate-400">${ov ? `Ընդհանուր RPS՝ <b class="text-emerald-300">${ov.avg_rps}</b> • Brier՝ <b>${ov.avg_brier}</b> • Ավտո-վերլուծված՝ ${ov.count} խաղ` : 'Ամեն ավարտված խաղ ավտոմատ կվերլուծվի և կավելացվի այստեղ։'}</div>
          <div class="flex flex-wrap gap-1.5 text-[10px] text-slate-300 pt-1">
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">Home Adv: <b>${data.weights.football_home_adv}</b></span>
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">DC Rho: <b>${data.weights.dixon_coles_rho}</b></span>
            <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">NBA Home: <b>+${data.weights.nba_home_pts} pts</b></span>
          </div>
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