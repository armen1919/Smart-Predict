import asyncio
import math
import os
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from sqlalchemy import Boolean, Column, DateTime, Float, Integer, JSON, String, Text, create_engine
from sqlalchemy.orm import Session, declarative_base, sessionmaker

load_dotenv()

# =============================================================================
# 1. CONFIG & DATABASE (v4.0 — FULL AUTO, DEEP OBJECTIVE VERDICT, PLAYER PROPS)
# =============================================================================
DATABASE_URL = os.getenv("DATABASE_URL", "").strip() or "sqlite:///./fairline_v4.db"
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

SPORTMONKS_API_TOKEN = os.getenv("SPORTMONKS_API_TOKEN", "").strip()
BALLDONTLIE_API_KEY = os.getenv("BALLDONTLIE_API_KEY", "").strip()
ANALYST_PIN = os.getenv("ANALYST_PIN", "2026").strip()
YEREVAN_TZ = timezone(timedelta(hours=4))

SPORTMONKS_LEAGUES = {
    2: {"code": "UCL", "name": "Չեմպիոնների լիգա (UCL)", "avg_goals": 1.48},
    5: {"code": "UEL", "name": "Եվրոպա լիգա (UEL)", "avg_goals": 1.42},
    2286: {"code": "UECL", "name": "Կոնֆերենցիաների լիգա", "avg_goals": 1.40},
    8: {"code": "EPL", "name": "Անգլիա • Premier League", "avg_goals": 1.46},
    564: {"code": "LaLiga", "name": "Իսպանիա • La Liga", "avg_goals": 1.32},
    384: {"code": "SerieA", "name": "Իտալիա • Serie A", "avg_goals": 1.34},
    82: {"code": "Bundesliga", "name": "Գերմանիա • Bundesliga", "avg_goals": 1.62},
    301: {"code": "Ligue1", "name": "Ֆրանսիա • Ligue 1", "avg_goals": 1.38},
    271: {"code": "Superliga", "name": "Դանիա • Superliga", "avg_goals": 1.45},
    501: {"code": "Premiership", "name": "Շոտլանդիա • Premiership", "avg_goals": 1.42},
}

connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

CACHE: Dict[str, Any] = {"matches_payload": None, "matches_ts": 0.0}
SYNC_META: Dict[str, Any] = {
    "last_sync": "Թարմացվում է...",
    "nba_http": "—",
    "fb_http": "—",
    "nba_players_ok": False,
    "fb_players_ok": False,
    "auto_settled": 0,
}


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
    version = Column(Float, default=4.0)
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


# =============================================================================
# 2. QUANT PRICING ENGINES + OBJECTIVE VERDICT GENERATOR
# =============================================================================
def _poisson_pmf(k: int, lam: float) -> float:
    return (1.0 if k == 0 else 0.0) if lam <= 0 else (math.exp(-lam) * (lam ** k)) / math.factorial(k)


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

    # Objective Best Verdict Synthesis (highest mathematical clarity & lowest variance)
    candidates = [
        {"market": f"{m.home_team} Հաղթանակ (1)", "prob": p1, "odd": _to_fair_odd(p1), "reason": f"Տանտերերի սպասվող գոլերի առավելությունը ({lam_h:.2f} vs {lam_a:.2f}) ձևավորում է հստակ ուժային գերազանցություն։"},
        {"market": f"{m.away_team} Հաղթանակ (2)", "prob": p2, "odd": _to_fair_odd(p2), "reason": f"Հյուրերը գերազանցում են սպասվող գոլերով ({lam_a:.2f} vs {lam_h:.2f})՝ անգամ արտագնա դաշտում։"},
        {"market": f"{m.home_team} Չի պարտվի (1X)", "prob": p1 + px, "odd": _to_fair_odd(p1 + px), "reason": "Տանտերերի հավասարակշռված պաշտպանությունը նվազագույնի է հասցնում պարտության ռիսկը։"},
        {"market": f"{m.away_team} Չի պարտվի (X2)", "prob": p2 + px, "odd": _to_fair_odd(p2 + px), "reason": "Հյուրերի կայուն գոլային պոտենցիալը ապահովում է կրկնակի ելքի բարձր հավանականություն։"},
        {"market": "Ընդհանուր Տոտալ Over 2.5", "prob": p_o25, "odd": _to_fair_odd(p_o25), "reason": f"Սպասվող ընդհանուր գոլերը ({lam_h + lam_a:.2f}) բարձր են՝ երկու կողմից ստեղծվող պահերի հաշվին։"},
        {"market": "Ընդհանուր Տոտալ Under 2.5", "prob": p_u25, "odd": _to_fair_odd(p_u25), "reason": f"Փակ ու կարգապահ խաղի պրոֆիլ՝ ցածր սպասվող տոտալով ({lam_h + lam_a:.2f} գոլ)։"},
    ]
    # Prefer balanced objective odds range (1.35 - 2.25) with highest probability
    balanced = [c for c in candidates if 1.30 <= c["odd"] <= 2.30]
    best = max(balanced or candidates, key=lambda c: c["prob"])
    verdict = {
        "pick": best["market"],
        "prob_pct": round(best["prob"] * 100, 1),
        "fair_odd": best["odd"],
        "reason": best["reason"],
        "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {best['odd']} գործակից։",
    }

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
        "verdict": verdict,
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

    # Objective Best Verdict Synthesis for NBA
    if abs(diff) >= 5.5:
        fav = m.home_team if diff > 0 else m.away_team
        fav_p = p1 if diff > 0 else p2
        safe_sp = round((-diff + (3.0 if diff > 0 else -3.0)) * 2) / 2
        p_safe = _norm_cdf((diff + safe_sp) / w["nba_margin_sigma"]) if diff > 0 else (1.0 - _norm_cdf((diff + safe_sp) / w["nba_margin_sigma"]))
        verdict = {
            "pick": f"{fav} Հաղթանակ (Moneyline)",
            "prob_pct": round(fav_p * 100, 1),
            "fair_odd": _to_fair_odd(fav_p),
            "reason": f"Մոդելը գնահատում է {abs(diff):.1f} միավորի մաքուր առավելություն (ORtg/DRtg և հանգստի հաշվառմամբ)։ Ավելի ապահով ֆորա՝ {safe_sp:+.1f} ({round(p_safe*100,1)}%)։",
            "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {_to_fair_odd(fav_p)} գործակից։",
        }
    else:
        tot_side = "Over" if pace >= 100.5 else "Under"
        safe_t = main_tot - 3.0 if tot_side == "Over" else main_tot + 3.0
        p_t = (1.0 - _norm_cdf((safe_t - tot) / w["nba_total_sigma"])) if tot_side == "Over" else _norm_cdf((safe_t - tot) / w["nba_total_sigma"])
        verdict = {
            "pick": f"Հավասար խաղ • Տոտալ {tot_side} {safe_t}",
            "prob_pct": round(p_t * 100, 1),
            "fair_odd": _to_fair_odd(p_t),
            "reason": f"Թիմերը մոտ են ուժերով (տարբերությունը՝ {abs(diff):.1f} մվ), ուստի առավել օբյեկտիվ է խաղալ տեմպի (Pace {pace:.1f}) և սպասվող {tot:.1f} տոտալի վրա։",
            "value_rule": f"Օբյեկտիվ արժեք (+EV) ունի, եթե բուքմեյքերը տալիս է > {_to_fair_odd(p_t)} գործակից։",
        }

    return {
        "mu_h": round(mu_h, 1), "mu_a": round(mu_a, 1), "pace": round(pace, 1), "exp_diff": round(diff, 1),
        "p1": round(p1, 4), "p2": round(p2, 4), "odd1": _to_fair_odd(p1), "odd2": _to_fair_odd(p2),
        "ah_line": main_sp, "p_ah_home": mah["p_home"], "p_ah_away": mah["p_away"],
        "odd_ah_home": mah["odd_home"], "odd_ah_away": mah["odd_away"], "ah_ladder": ah_ladder,
        "total_line": main_tot, "p_over": mtot["p_over"], "p_under": mtot["p_under"],
        "odd_over": mtot["odd_over"], "odd_under": mtot["odd_under"], "totals_ladder": totals_ladder,
        "team_totals": {"home_line": round(mu_h * 2) / 2, "away_line": round(mu_a * 2) / 2},
        "first_half": {"spread": round((-diff * 0.51) * 2) / 2, "total": round((tot * 0.505) * 2) / 2},
        "verdict": verdict,
    }


def w_dict(w: ModelWeights) -> Dict[str, float]:
    return {
        "football_home_adv": w.football_home_adv, "dixon_coles_rho": w.dixon_coles_rho,
        "fatigue_impact": w.fatigue_impact, "lineup_impact_scale": w.lineup_impact_scale,
        "first_half_goal_share": w.first_half_goal_share, "nba_home_pts": w.nba_home_pts,
        "nba_b2b_penalty": w.nba_b2b_penalty, "nba_margin_sigma": w.nba_margin_sigma,
        "nba_total_sigma": w.nba_total_sigma, "version": w.version,
    }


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
    db.add(CalibrationLog(
        match_id=m.id, sport=m.sport, league=m.league,
        match_label=f"{m.home_team} {sh}-{sa} {m.away_team} ({m.league})",
        pred_summary=ps, actual_summary=act, rps_score=round(rps, 4),
        brier_score=round(brier, 4), log_loss=round(ll, 4),
        verdict_type="adjusted" if "շտկվեց" in vt else "accurate", verdict_text=vt, adjustments=adj,
    ))


# =============================================================================
# 3. CONCURRENT AUTO-SYNC + PLAYER INJURIES / STATS + AUTO-SETTLE
# =============================================================================
async def _fetch_nba(client: httpx.AsyncClient, today: date):
    if not BALLDONTLIE_API_KEY:
        return "off", [], [], []
    h = {"Authorization": BALLDONTLIE_API_KEY}
    r_up, r_hi, r_inj = await asyncio.gather(
        client.get("https://api.balldontlie.io/v1/games", params={"start_date": today.isoformat(), "end_date": (today + timedelta(days=3)).isoformat(), "per_page": 50}, headers=h),
        client.get("https://api.balldontlie.io/v1/games", params={"start_date": (today - timedelta(days=12)).isoformat(), "end_date": today.isoformat(), "per_page": 100}, headers=h),
        client.get("https://api.balldontlie.io/v1/player_injuries", params={"per_page": 100}, headers=h),
    )
    up = r_up.json().get("data", []) if r_up.status_code == 200 else []
    hi = r_hi.json().get("data", []) if r_hi.status_code == 200 else []
    inj = r_inj.json().get("data", []) if r_inj.status_code == 200 else []
    SYNC_META["nba_players_ok"] = r_inj.status_code == 200
    return str(r_up.status_code), up, hi, inj


async def _fetch_football(client: httpx.AsyncClient, today: date):
    if not SPORTMONKS_API_TOKEN:
        return "off", [], []
    ru, rh = await asyncio.gather(
        client.get(f"https://api.sportmonks.com/v3/football/fixtures/between/{today.isoformat()}/{(today + timedelta(days=5)).isoformat()}", params={"api_token": SPORTMONKS_API_TOKEN, "include": "participants;league;lineups", "per_page": 50}),
        client.get(f"https://api.sportmonks.com/v3/football/fixtures/between/{(today - timedelta(days=14)).isoformat()}/{today.isoformat()}", params={"api_token": SPORTMONKS_API_TOKEN, "include": "scores;xGFixture", "per_page": 50}),
    )
    up = ru.json().get("data", []) if ru.status_code == 200 else []
    hi = rh.json().get("data", []) if rh.status_code == 200 else []
    SYNC_META["fb_players_ok"] = ru.status_code == 200
    return str(ru.status_code), up, hi


async def sync_live_apis() -> str:
    db = SessionLocal()
    nba_n = fb_n = auto_settled = 0
    today = date.today()
    try:
        db.query(MatchRecord).filter(MatchRecord.id.like("demo-%")).delete(synchronize_session=False)
        async with httpx.AsyncClient(timeout=22.0) as client:
            (nba_st, nba_up, nba_hi, nba_inj), (fb_st, fb_up, fb_hi) = await asyncio.gather(
                _fetch_nba(client, today),
                _fetch_football(client, today),
            )
        SYNC_META["nba_http"] = nba_st
        SYNC_META["fb_http"] = fb_st

        # Map real NBA injuries by team_id (if ALL-STAR/GOAT active)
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
            h_inj = inj_by_team.get(ht["id"], [])[:5]
            a_inj = inj_by_team.get(at["id"], [])[:5]
            players_payload = (
                [{"team": ht["full_name"], "side": "home", **x} for x in h_inj]
                + [{"team": at["full_name"], "side": "away", **x} for x in a_inj]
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

        fb_hist: Dict[int, List[Dict[str, Any]]] = {}
        for fx in fb_hi:
            cur = [s for s in fx.get("scores", []) if s.get("description") == "CURRENT"]
            if len(cur) < 2:
                continue
            p0, p1 = cur[0], cur[1]
            id0, g0 = p0.get("participant_id"), p0.get("score", {}).get("goals")
            id1, g1 = p1.get("participant_id"), p1.get("score", {}).get("goals")
            if id0 and id1 and g0 is not None and g1 is not None:
                fb_hist.setdefault(id0, []).append({"gf": float(g0), "ga": float(g1)})
                fb_hist.setdefault(id1, []).append({"gf": float(g1), "ga": float(g0)})
                mid = f"sm_{fx['id']}"
                ex = db.query(MatchRecord).filter(MatchRecord.id == mid, MatchRecord.settled == False).first()
                if ex and fx.get("state_id") in (5, 7, 8):
                    _apply_settlement(db, ex, int(g0), int(g1), float(g0), float(g1))
                    auto_settled += 1

        for fx in fb_up:
            meta = SPORTMONKS_LEAGUES.get(fx.get("league_id"))
            if not meta:
                continue
            ps = fx.get("participants", [])
            h = next((p for p in ps if p.get("meta", {}).get("location") == "home"), None)
            a = next((p for p in ps if p.get("meta", {}).get("location") == "away"), None)
            if not h or not a:
                continue
            avg_g = meta["avg_goals"]
            def _fb_prof(tid: int):
                hl = fb_hist.get(tid, [])
                if not hl:
                    return avg_g, avg_g, 0, "բազային միջին"
                att = round((sum(x["gf"] for x in hl) + 3.0 * avg_g) / (len(hl) + 3.0), 2)
                dfn = round((sum(x["ga"] for x in hl) + 3.0 * avg_g) / (len(hl) + 3.0), 2)
                return att, dfn, len(hl), f"{len(hl)} խաղ՝ {att:.2f}/{dfn:.2f}"
            ha, hd, hn, htxt = _fb_prof(h["id"])
            aa, ad, an, atxt = _fb_prof(a["id"])
            ko = format_yerevan_time(fx.get("starting_at", ""))
            lineups = [
                {"team": h["name"] if lp.get("team_id") == h["id"] else a["name"], "name": lp.get("player_name", ""), "status": f"#{lp.get('jersey_number','')}", "desc": "Մեկնարկային / Հայտացուցակ"}
                for lp in (fx.get("lineups") or [])[:16] if lp.get("player_name")
            ]
            badge = f"🟢 100% իրական տվյալ ({min(hn, an)}+ խաղ)" if min(hn, an) >= 2 else "🟡 Լիգայի միջին բազա"
            notes = [badge, f"{h['name']} (Տ)՝ {htxt}", f"{a['name']} (Հ)՝ {atxt}"]
            mid = f"sm_{fx['id']}"
            ex = db.query(MatchRecord).filter(MatchRecord.id == mid).first()
            if ex and not ex.settled:
                ex.kickoff_time, ex.home_npxg, ex.home_xga, ex.away_npxg, ex.away_xga, ex.notes, ex.players = ko, ha, hd, aa, ad, notes, lineups
                fb_n += 1
            elif not ex:
                db.add(MatchRecord(
                    id=mid, external_id=str(fx["id"]), sport="football", league=meta["code"],
                    league_label=meta["name"], kickoff_time=ko,
                    home_team=f"{h['name']} (Տ)", away_team=f"{a['name']} (Հ)",
                    league_avg_goals=avg_g, home_npxg=ha, home_xga=hd, away_npxg=aa, away_xga=ad,
                    notes=notes, players=lineups,
                ))
                fb_n += 1

        db.commit()
        SYNC_META["last_sync"] = datetime.now(YEREVAN_TZ).strftime("%d.%m • %H:%M YVN")
        SYNC_META["auto_settled"] += auto_settled
        invalidate_cache()
    finally:
        db.close()
    return f"NBA: {nba_n} (HTTP {nba_st}) • Ֆուտբոլ: {fb_n} (HTTP {fb_st}) • Ավտո-ավարտված: {auto_settled}"


# =============================================================================
# 4. FASTAPI APP & BEAUTIFUL HANDS-FREE v4.0 UI
# =============================================================================
app = FastAPI(title="FairLine Pro v4.0", version="4.0.0")
scheduler = AsyncIOScheduler()


@app.on_event("startup")
async def startup():
    Base.metadata.create_all(bind=engine)
    db = SessionLocal()
    try:
        w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
        if not w:
            db.add(ModelWeights(id=1, version=4.0))
        elif w.version < 4.0:
            w.version = 4.0
        db.commit()
    finally:
        db.close()
    scheduler.add_job(sync_live_apis, "interval", minutes=30, id="auto_sync_30m", replace_existing=True)
    scheduler.start()
    asyncio.create_task(sync_live_apis())


class LoginReq(BaseModel):
    pin: str


@app.post("/api/auth")
def auth(req: LoginReq):
    if req.pin.strip() != ANALYST_PIN:
        raise HTTPException(status_code=401, detail="Սխալ PIN կոդ")
    return {"ok": True, "sync_meta": SYNC_META}


@app.get("/api/matches")
def matches(db: Session = Depends(get_db)):
    now = time.time()
    if CACHE["matches_payload"] and (now - CACHE["matches_ts"]) < 30.0:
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


@app.get("/api/audit")
def audit(db: Session = Depends(get_db)):
    logs = db.query(CalibrationLog).order_by(CalibrationLog.id.desc()).limit(50).all()
    w = db.query(ModelWeights).filter(ModelWeights.id == 1).first()
    def _agg(items):
        n = len(items)
        rps = sum(x.rps_score for x in items) / n
        return {"count": n, "avg_rps": round(rps, 4), "avg_brier": round(sum(x.brier_score for x in items) / n, 4), "status": "Ուժեղ (<0.198)" if rps <= 0.198 else "Կայուն"}
    by_lg = {}
    for l in logs:
        by_lg.setdefault(l.league, []).append(l)
    return {
        "weights": w_dict(w), "sync_meta": SYNC_META,
        "audit": {"overall": _agg(logs) if logs else None, "by_league": [{"league": k, **_agg(v)} for k, v in sorted(by_lg.items())]},
        "logs": [{"match_label": l.match_label, "pred_summary": l.pred_summary, "actual_summary": l.actual_summary, "rps_score": l.rps_score, "brier_score": l.brier_score, "verdict_text": l.verdict_text, "adjustments": l.adjustments} for l in logs],
    }


@app.post("/api/sync-now")
async def sync_now():
    return {"added": await sync_live_apis(), "sync_meta": SYNC_META}


EMBEDDED_HTML = """<!DOCTYPE html>
<html lang="hy" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>FairLine Pro v4.0 — Ավտոմատ Fair Odds & Վերլուծություն</title>
  <script src="https://cdn.tailwindcss.com/3.4.17"></script>
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet" />
  <style>
    body { background: #070b14; color: #e5e7eb; font-family: 'Inter', system-ui, sans-serif; }
    .tabular-nums { font-variant-numeric: tabular-nums; }
    .glass { background: linear-gradient(180deg, #131c2e 0%, #0d1422 100%); border: 1px solid #22304a; }
    .verdict-box { background: linear-gradient(135deg, rgba(16,185,129,0.12) 0%, rgba(6,182,212,0.10) 100%); border: 1px solid rgba(16,185,129,0.35); }
  </style>
</head>
<body class="min-h-screen antialiased">
  <div id="login-screen" class="min-h-screen flex items-center justify-center p-4">
    <div class="glass w-full max-w-sm rounded-2xl p-6 shadow-2xl space-y-4">
      <div>
        <span class="px-2 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 text-[10px] font-bold">v4.0 • 100% ԱՎՏՈՄԱՏ</span>
        <h1 class="text-xl font-bold text-white mt-1.5">FairLine Pro</h1>
        <p class="text-xs text-slate-400 mt-0.5">Անկախ Fair Odds • Խորը վերլուծություն • Ինքնազարգացում</p>
      </div>
      <form id="pin-form" class="space-y-3">
        <input id="pin-input" type="password" placeholder="Մուտքի PIN կոդ" required
          class="w-full px-3.5 py-2.5 rounded-xl bg-slate-900 border border-slate-700 text-sm text-white" />
        <div id="pin-err" class="hidden text-xs text-rose-400"></div>
        <button type="submit" class="w-full py-2.5 rounded-xl bg-gradient-to-r from-cyan-500 to-emerald-500 text-slate-950 font-bold text-sm">Մուտք գործել</button>
      </form>
    </div>
  </div>

  <div id="main-app" class="hidden max-w-5xl mx-auto p-3.5 sm:p-6 space-y-4">
    <header class="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-slate-800">
      <div>
        <div class="flex items-center gap-2">
          <h1 class="text-lg font-extrabold text-white tracking-tight">FairLine Pro v4.0</h1>
          <span class="px-2 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 text-[10px] font-bold flex items-center gap-1">
            <span class="w-1.5 h-1.5 rounded-full bg-emerald-400 animate-pulse"></span> ԱՎՏՈՄԱՏ
          </span>
        </div>
        <p id="sync-status" class="text-[11px] text-slate-400 mt-0.5"></p>
      </div>
      <div class="flex items-center gap-1.5">
        <button id="tab-matches-btn" class="px-3 py-1.5 rounded-lg bg-cyan-500/20 text-cyan-300 border border-cyan-500/30 text-xs font-semibold">Խաղեր</button>
        <button id="tab-audit-btn" class="px-3 py-1.5 rounded-lg bg-slate-900 text-slate-400 text-xs font-semibold">Ինքնազարգացում</button>
      </div>
    </header>

    <div id="filter-bar" class="flex flex-wrap gap-1.5">
      <button data-sport="all" class="sport-btn px-3 py-1.5 rounded-lg bg-cyan-500 text-slate-950 text-xs font-bold">Բոլորը</button>
      <button data-sport="football" class="sport-btn px-3 py-1.5 rounded-lg bg-slate-900 text-slate-300 text-xs font-medium">Ֆուտբոլ</button>
      <button data-sport="nba" class="sport-btn px-3 py-1.5 rounded-lg bg-slate-900 text-slate-300 text-xs font-medium">NBA</button>
    </div>

    <section id="view-matches" class="space-y-4"></section>
    <section id="view-audit" class="hidden space-y-3"></section>
  </div>

  <script>
    let allMatches = [];
    let activeSport = 'all';
    let subTabs = {};

    function setSub(id, tab) { subTabs[id] = tab; renderMatches(); }

    async function loadMatches() {
      const res = await fetch('/api/matches');
      const data = await res.json();
      allMatches = data.matches || [];
      const sm = data.sync_meta || {};
      document.getElementById('sync-status').textContent =
        `Ավտո-թարմացում՝ ${sm.last_sync || '—'} • NBA (${sm.nba_http}) • Ֆուտբոլ (${sm.fb_http})`;
      renderMatches();
    }

    function renderMatches() {
      const box = document.getElementById('view-matches');
      const list = activeSport === 'all' ? allMatches : allMatches.filter(m => m.sport === activeSport);
      if (!list.length) {
        box.innerHTML = '<div class="glass rounded-2xl p-6 text-center text-xs text-slate-400">Այս բաժնում այս պահին առաջիկա խաղեր չկան (համակարգն ավտոմատ ստուգում է ամեն 30 րոպեն մեկ)։</div>';
        return;
      }
      box.innerHTML = list.map(m => {
        const f = m.fair;
        const v = f.verdict;
        const isFb = m.sport === 'football';
        const tab = subTabs[m.id] || 'positions';

        let body = '';
        if (tab === 'positions') {
          body = isFb ? `
            <div class="space-y-2.5">
              <!-- 1X2 Visual Bar -->
              <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800 space-y-2">
                <div class="flex justify-between text-[11px] text-slate-400 font-semibold">
                  <span>Ելք (1X2)</span>
                  <span class="text-cyan-300 tabular-nums">Սպասվող գոլեր՝ ${f.lam_h} — ${f.lam_a}</span>
                </div>
                <div class="grid grid-cols-3 gap-2 text-center tabular-nums">
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">1 (Տանտեր)</div><div class="text-sm font-bold text-white">${f.odd1}</div><div class="text-[10px] text-cyan-300">${(f.p1*100).toFixed(1)}%</div></div>
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">X (Ոչ-ոքի)</div><div class="text-sm font-bold text-white">${f.oddx}</div><div class="text-[10px] text-slate-300">${(f.px*100).toFixed(1)}%</div></div>
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">2 (Հյուր)</div><div class="text-sm font-bold text-white">${f.odd2}</div><div class="text-[10px] text-cyan-300">${(f.p2*100).toFixed(1)}%</div></div>
                </div>
                <div class="flex flex-wrap gap-1.5 text-[10px] text-slate-300 tabular-nums">
                  <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">1X: <b>${f.double_chance['1X']}</b></span>
                  <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">X2: <b>${f.double_chance['X2']}</b></span>
                  <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-800">Ֆորա 0 (DNB): Տ <b>${f.dnb.home}</b> / Հ <b>${f.dnb.away}</b></span>
                </div>
              </div>
              <!-- Handicap & Total -->
              <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5 tabular-nums">
                <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-cyan-300">Ասիական Ֆորա (${f.ah_line > 0 ? '+' : ''}${f.ah_line})</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Տանտեր</div><div class="font-bold text-white">${f.odd_ah_home}</div><div class="text-[10px] text-cyan-300">${(f.p_ah_home*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Հյուր</div><div class="font-bold text-white">${f.odd_ah_away}</div><div class="text-[10px] text-slate-300">${(f.p_ah_away*100).toFixed(1)}%</div></div>
                  </div>
                </div>
                <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-emerald-300">Ընդհանուր Տոտալ (${f.total_line}) • BTTS ${f.btts.yes}</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Over ${f.total_line}</div><div class="font-bold text-emerald-300">${f.odd_over}</div><div class="text-[10px] text-slate-300">${(f.p_over*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Under ${f.total_line}</div><div class="font-bold text-white">${f.odd_under}</div><div class="text-[10px] text-slate-300">${(f.p_under*100).toFixed(1)}%</div></div>
                  </div>
                </div>
              </div>
            </div>` : `
            <div class="space-y-2.5 tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800 space-y-2">
                <div class="flex justify-between text-[11px] text-slate-400 font-semibold">
                  <span>Հաղթանակ (Moneyline)</span>
                  <span class="text-amber-300">Սպասվող հաշիվ՝ ${f.mu_h} — ${f.mu_a} (Pace ${f.pace})</span>
                </div>
                <div class="grid grid-cols-2 gap-2 text-center">
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">1 (Տանտեր)</div><div class="text-sm font-bold text-white">${f.odd1}</div><div class="text-[10px] text-cyan-300">${(f.p1*100).toFixed(1)}%</div></div>
                  <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">2 (Հյուր)</div><div class="text-sm font-bold text-white">${f.odd2}</div><div class="text-[10px] text-cyan-300">${(f.p2*100).toFixed(1)}%</div></div>
                </div>
              </div>
              <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
                <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-cyan-300">Ֆորա / Spread (${f.ah_line > 0 ? '+' : ''}${f.ah_line}) • 1-ին կես՝ ${f.first_half.spread}</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Տ (${f.ah_line > 0 ? '+' : ''}${f.ah_line})</div><div class="font-bold text-white">${f.odd_ah_home}</div><div class="text-[10px] text-cyan-300">${(f.p_ah_home*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Հ (${-f.ah_line > 0 ? '+' : ''}${-f.ah_line})</div><div class="font-bold text-white">${f.odd_ah_away}</div><div class="text-[10px] text-slate-300">${(f.p_ah_away*100).toFixed(1)}%</div></div>
                  </div>
                </div>
                <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800 space-y-1.5">
                  <div class="text-[11px] font-semibold text-emerald-300">Տոտալ (${f.total_line}) • Թիմային՝ ${f.team_totals.home_line} / ${f.team_totals.away_line}</div>
                  <div class="grid grid-cols-2 gap-2 text-center text-xs">
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Over ${f.total_line}</div><div class="font-bold text-emerald-300">${f.odd_over}</div><div class="text-[10px] text-slate-300">${(f.p_over*100).toFixed(1)}%</div></div>
                    <div class="p-2 rounded-lg bg-slate-900 border border-slate-800"><div class="text-[10px] text-slate-400">Under ${f.total_line}</div><div class="font-bold text-white">${f.odd_under}</div><div class="text-[10px] text-slate-300">${(f.p_under*100).toFixed(1)}%</div></div>
                  </div>
                </div>
              </div>
            </div>`;
        } else if (tab === 'ladders') {
          body = `
            <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5 text-xs tabular-nums">
              <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800">
                <div class="font-semibold text-cyan-300 mb-1.5">Ֆորայի սանդղակ</div>
                ${f.ah_ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>${r.line>0?'+':''}${r.line}</span><span>Տ <b>${r.odd_home}</b> (${(r.p_home*100).toFixed(0)}%) | Հ <b>${r.odd_away}</b></span></div>`).join('')}
              </div>
              <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800">
                <div class="font-semibold text-emerald-300 mb-1.5">Տոտալների սանդղակ</div>
                ${f.totals_ladder.map(r => `<div class="flex justify-between border-b border-slate-800/60 py-1"><span>O/U ${r.line}</span><span>O <b>${r.odd_over}</b> (${(r.p_over*100).toFixed(0)}%) | U <b>${r.odd_under}</b></span></div>`).join('')}
              </div>
            </div>`;
        } else {
          body = m.players.length ? `
            <div class="grid grid-cols-1 sm:grid-cols-2 gap-2 text-xs">
              ${m.players.map(p => `
                <div class="p-2.5 rounded-xl bg-slate-950/70 border border-slate-800">
                  <div class="flex justify-between"><b class="text-white">${p.name}</b><span class="text-amber-300 text-[10px] font-semibold">${p.status}</span></div>
                  <div class="text-[11px] text-slate-400">${p.team}${p.desc ? ' • ' + p.desc : ''}</div>
                </div>`).join('')}
            </div>` : `
            <div class="p-3 rounded-xl bg-slate-950/70 border border-slate-800 text-xs text-slate-400">
              Խաղացողների իրական վնասվածքներն ու անհատական ցուցանիշներն ավտոմատ հայտնվում են հենց խաղից առաջ (կամ BALLDONTLIE ALL-STAR/GOAT փաթեթի դեպքում՝ ամբողջ օրը)։ Կեղծ թվեր չեն ցուցադրվում։
            </div>`;
        }

        return `
          <article class="glass rounded-2xl p-4 space-y-3 shadow-lg">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div>
                <span class="text-[10px] px-2 py-0.5 rounded-md bg-cyan-500/15 text-cyan-300 font-semibold">${m.league_label}</span>
                <span class="text-[11px] text-slate-400 ml-1.5 tabular-nums">${m.kickoff_time}</span>
                <h2 class="text-base font-extrabold text-white mt-1">${m.home_team} <span class="text-slate-500 font-normal">vs</span> ${m.away_team}</h2>
              </div>
              <div class="flex gap-1.5">
                <button onclick="setSub('${m.id}','positions')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='positions'?'bg-cyan-500 text-slate-950 font-bold':'bg-slate-900 text-slate-300'}">Պոզիցիաներ</button>
                <button onclick="setSub('${m.id}','ladders')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='ladders'?'bg-cyan-500 text-slate-950 font-bold':'bg-slate-900 text-slate-300'}">Սանդղակ</button>
                <button onclick="setSub('${m.id}','players')" class="px-2.5 py-1 rounded-lg text-[11px] ${tab==='players'?'bg-cyan-500 text-slate-950 font-bold':'bg-slate-900 text-slate-300'}">Խաղացողներ (${m.players.length})</button>
              </div>
            </div>

            ${body}

            <!-- Deep Objective Analysis & Final Best Verdict Box -->
            <div class="verdict-box rounded-xl p-3.5 space-y-2">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="text-[11px] font-bold uppercase tracking-wider text-emerald-300">Ամենաօբյեկտիվ վերջնական տարբերակ</div>
                <span class="px-2.5 py-0.5 rounded-full bg-emerald-500/20 text-emerald-200 text-xs font-bold tabular-nums">Fair ${v.fair_odd} (${v.prob_pct}%)</span>
              </div>
              <div class="text-sm font-bold text-white">${v.pick}</div>
              <p class="text-xs text-slate-200 leading-relaxed">${v.reason} <span class="text-cyan-300 font-medium">${v.value_rule}</span></p>
              <div class="pt-2 border-t border-emerald-500/20 text-[11px] text-slate-300 space-y-0.5">
                ${m.notes.map(n => `<div>• ${n}</div>`).join('')}
              </div>
            </div>
          </article>`;
      }).join('');
    }

    async function loadAudit() {
      const res = await fetch('/api/audit');
      const data = await res.json();
      const box = document.getElementById('view-audit');
      const ov = data.audit.overall;
      box.innerHTML = `
        <div class="glass rounded-2xl p-4 text-xs">
          <div class="text-sm font-bold text-white">Ինքնազարգացման Աուդիտ (v${data.weights.version})</div>
          <div class="text-slate-400 mt-1">${ov ? `Ընդհանուր RPS: <b class="text-emerald-300">${ov.avg_rps}</b> • Brier: <b>${ov.avg_brier}</b> • Ավտո-վերլուծված՝ ${ov.count} խաղ` : 'Ամեն ավարտված խաղ ավտոմատ կվերլուծվի և կավելացվի այստեղ։'}</div>
        </div>
        ${data.logs.map(l => `
          <div class="glass rounded-xl p-3.5 text-xs space-y-1">
            <div class="flex justify-between"><b class="text-white">${l.match_label}</b><span class="text-emerald-300">${l.verdict_text}</span></div>
            <div class="text-slate-400">${l.pred_summary} | ${l.actual_summary}</div>
            <div class="text-slate-300">RPS: <b>${l.rps_score}</b> • Brier: <b>${l.brier_score}</b> — ${l.adjustments}</div>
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
      setInterval(loadMatches, 60000); // Auto-refresh UI every 60 seconds hands-free
    });

    document.querySelectorAll('.sport-btn').forEach(btn => {
      btn.addEventListener('click', () => {
        activeSport = btn.dataset.sport;
        document.querySelectorAll('.sport-btn').forEach(b => {
          b.className = b.dataset.sport === activeSport ? 'sport-btn px-3 py-1.5 rounded-lg bg-cyan-500 text-slate-950 text-xs font-bold' : 'sport-btn px-3 py-1.5 rounded-lg bg-slate-900 text-slate-300 text-xs font-medium';
        });
        renderMatches();
      });
    });

    document.getElementById('tab-matches-btn').addEventListener('click', () => {
      document.getElementById('view-matches').classList.remove('hidden');
      document.getElementById('view-audit').classList.add('hidden');
      document.getElementById('filter-bar').classList.remove('hidden');
      loadMatches();
    });
    document.getElementById('tab-audit-btn').addEventListener('click', () => {
      document.getElementById('view-matches').classList.add('hidden');
      document.getElementById('view-audit').classList.remove('hidden');
      document.getElementById('filter-bar').classList.add('hidden');
      loadAudit();
    });
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def home():
    return EMBEDDED_HTML