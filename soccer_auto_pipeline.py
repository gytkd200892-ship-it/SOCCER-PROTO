"""
축구 프로토 매일 자동화 파이프라인 (ESPN 공개 API -> Elo/공수 레이팅 -> upcoming_games JSON)
----------------------------------------------------------------------------------------
유료 API 키 없이 ESPN 공개 스코어보드 API(urllib 표준 라이브러리)로 아래 9개 대회를 수집합니다:
  - 유럽 5대 리그: eng.1, esp.1, ita.1, ger.1, fra.1
  - 유럽 대항전: uefa.champions, uefa.europa
  - 아시아 리그: kor.1 (K리그1), jpn.1 (J1리그)

실행:
  python3 soccer_auto_pipeline.py
  python3 soccer_auto_pipeline.py --demo
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import math
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional, Tuple

DATA_DIR = Path("data")
GAMES_CSV = DATA_DIR / "soccer_games.csv"
RATINGS_JSON = DATA_DIR / "soccer_ratings.json"

LEAGUES = [
    ("EPL", "eng.1", 1.18, 2.75),
    ("CHAMP", "eng.2", 1.17, 2.55),
    ("LALIGA", "esp.1", 1.20, 2.55),
    ("SERIE", "ita.1", 1.16, 2.50),
    ("BUNDES", "ger.1", 1.19, 3.05),
    ("LIGUE1", "fra.1", 1.18, 2.65),
    ("UCL", "uefa.champions", 1.17, 2.90),
    ("UEL", "uefa.europa", 1.17, 2.75),
    ("KLEAGUE", "kor.1", 1.15, 2.45),
    ("JLEAGUE", "jpn.1", 1.15, 2.55),
]

# 리그별 초기 Elo 차등 부여 (이종 리그·컵대회 전력 과대평가 방지)
LEAGUE_BASE_ELO: Dict[str, float] = {
    "EPL": 1580.0,
    "LALIGA": 1560.0,
    "SERIE": 1550.0,
    "BUNDES": 1545.0,
    "LIGUE1": 1515.0,
    "UCL": 1570.0,
    "UEL": 1510.0,
    "CHAMP": 1410.0,
    "KLEAGUE": 1380.0,
    "JLEAGUE": 1390.0,
}

# 리그 간 중복 축약 코드 충돌 방지 (예: MIL = 밀월 vs AC 밀란)
TEAM_CODE_OVERRIDES: Dict[Tuple[str, str], str] = {
    ("CHAMP", "MIL"): "MLW",
    ("CHAMP", "밀월"): "MLW",
    ("SERIE", "MIL"): "ACM",
    ("SERIE", "AC 밀란"): "ACM",
}


# ESPN 영문 팀명 → 한글 표시명 자동 매핑 (주요 유럽·챔피언십·아시아)
KO_TEAM_NAMES: Dict[str, str] = {
    # EPL
    "Arsenal": "아스널", "Manchester City": "맨시티", "Liverpool": "리버풀",
    "Chelsea": "첼시", "Manchester United": "맨유", "Tottenham Hotspur": "토트넘",
    "Tottenham": "토트넘", "Newcastle United": "뉴캐슬", "Aston Villa": "애스턴 빌라",
    "Brighton & Hove Albion": "브라이턴", "Brighton": "브라이턴", "Brentford": "브렌트퍼드",
    "Fulham": "풀럼", "Everton": "에버턴", "Crystal Palace": "크리스털 팰리스",
    "AFC Bournemouth": "본머스", "Bournemouth": "본머스", "Nottingham Forest": "노팅엄",
    "Sunderland": "선덜랜드", "Leeds United": "리즈", "Ipswich Town": "입스위치",
    "Coventry City": "코번트리", "Hull City": "헐시티", "West Ham United": "웨스트햄",
    "Wolverhampton Wanderers": "울버햄프턴", "Wolves": "울버햄프턴",
    # EFL Championship
    "Swansea City": "스완지 시티", "Norwich City": "노리치 시티", "Cardiff City": "카디프 시티",
    "Millwall": "밀월", "Portsmouth": "포츠머스", "Watford": "왓포드",
    "Preston North End": "프레스턴", "Derby County": "더비 카운티", "Southampton": "사우샘프턴",
    "Leicester City": "레스터", "Burnley": "번리", "Sheffield United": "셰필드 유나이티드",
    "Middlesbrough": "미들즈브러", "West Bromwich Albion": "웨스트브롬", "Bristol City": "브리스틀 시티",
    "Queens Park Rangers": "QPR", "Stoke City": "스토크 시티", "Blackburn Rovers": "블랙번",
    "Birmingham City": "버밍엄 시티", "Wrexham": "렉섬", "Wrexham AFC": "렉섬", "Bolton Wanderers": "볼턴", "Charlton Athletic": "찰턴", "Lincoln City": "링컨 시티",
    # La Liga
    "Real Madrid": "레알 마드리드", "Barcelona": "바르셀로나", "Atletico Madrid": "아틀레티코",
    "Atlético Madrid": "아틀레티코", "Athletic Club": "아틀레틱 빌바오", "Real Sociedad": "레알 소시에다드",
    "Villarreal": "비야레알", "Real Betis": "레알 베티스", "Sevilla": "세비야", "Valencia": "발렌시아",
    "Girona": "지로나", "Celta Vigo": "셀타 비고",
    # Serie A
    "Internazionale": "인테르", "Inter Milan": "인테르", "AC Milan": "AC밀란",
    "Juventus": "유벤투스", "Napoli": "나폴리", "AS Roma": "AS로마", "Lazio": "라치오",
    "Atalanta": "아탈란타", "Fiorentina": "피오렌티나", "Bologna": "볼로냐", "Como": "코모",
    # Bundesliga
    "Bayern Munich": "바이에른 뮌헨", "Bayer Leverkusen": "레버쿠젠", "Borussia Dortmund": "도르트문트",
    "RB Leipzig": "라이프치히", "VfB Stuttgart": "슈투트가르트", "Eintracht Frankfurt": "프랑크푸르트",
    # Ligue 1
    "Paris Saint-Germain": "PSG", "AS Monaco": "모나코", "Marseille": "마르세유",
    "Lille": "릴", "Lyon": "리옹", "Lens": "랑스", "Nice": "니스",
    # K League / J League
    "Ulsan HD FC": "울산 HD", "Ulsan Hyundai": "울산 HD", "Jeonbuk Hyundai Motors": "전북 현대",
    "FC Seoul": "FC서울", "Pohang Steelers": "포항 스틸러스", "Gwangju FC": "광주FC",
    "Vissel Kobe": "비셀 고베", "Yokohama F. Marinos": "요코하마 F.마리노스",
    "Kawasaki Frontale": "가와사키 프론탈레", "Urawa Red Diamonds": "우라와 레즈",
}


def ko_team_name(name: str) -> str:
    n = (name or "").strip()
    if n in KO_TEAM_NAMES:
        return KO_TEAM_NAMES[n]
    for en, ko in KO_TEAM_NAMES.items():
        if en.lower() == n.lower():
            return ko
    return n

ESPN_SCOREBOARD = "https://site.api.espn.com/apis/site/v2/sports/soccer/{slug}/scoreboard?dates={dates}&limit=300"


def ensure_data_dir() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)


def fetch_json(url: str, timeout: int = 12) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_league_events(slug: str, date_str: str) -> List[dict]:
    try:
        data = fetch_json(ESPN_SCOREBOARD.format(slug=slug, dates=date_str))
        return data.get("events", []) or []
    except Exception as exc:
        if "HTTP Error 400" not in str(exc) or slug not in ("kor.1", "jpn.1"):
            print(f"  [경고] {slug} {date_str} 수집 생략: {exc}")
        return []


def load_existing_games() -> Dict[str, dict]:
    games: Dict[str, dict] = {}
    if not GAMES_CSV.exists():
        return games
    with GAMES_CSV.open("r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            gid = row.get("event_id", "").strip()
            if gid:
                games[gid] = row
    return games


def save_games(games: Dict[str, dict]) -> None:
    cols = [
        "event_id", "date", "league", "home_team", "home_code",
        "away_team", "away_code", "home_goals", "away_goals",
    ]
    rows = sorted(games.values(), key=lambda r: (r.get("date", ""), r.get("league", ""), r.get("event_id", "")))
    with GAMES_CSV.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({c: r.get(c, "") for c in cols})


def parse_event_competitors(ev: dict) -> Tuple[dict | None, dict | None]:
    comps = ev.get("competitions", [])
    if not comps:
        return None, None
    c_list = comps[0].get("competitors", [])
    home = next((c for c in c_list if c.get("homeAway") == "home"), None)
    away = next((c for c in c_list if c.get("homeAway") == "away"), None)
    return home, away


def expected_score(elo_a: float, elo_b: float, home_adv_elo: float = 55.0) -> float:
    return 1.0 / (1.0 + math.pow(10.0, -(elo_a + home_adv_elo - elo_b) / 400.0))


def compute_ratings(games: Dict[str, dict], k_factor: float = 20.0) -> Tuple[List[dict], Dict[str, List[datetime.date]]]:
    teams: Dict[str, dict] = {}
    recent_dates: Dict[str, List] = {}

    code_collisions: List[str] = []

    def resolve_code(raw_code: str, name: str, league: str) -> str:
        c = TEAM_CODE_OVERRIDES.get((league, raw_code)) or TEAM_CODE_OVERRIDES.get((league, name)) or raw_code
        if c in teams and teams[c]["league"] != league and teams[c]["name"] != name:
            if league not in ("UCL", "UEL") and teams[c]["league"] not in ("UCL", "UEL"):
                alt = f"{c}_{league[:2]}"
                code_collisions.append(f"{c}({teams[c]['league']}:{teams[c]['name']} vs {league}:{name})->{alt}")
                return alt
        return c

    def ensure_team(code: str, name: str, league: str) -> dict:
        if code not in teams:
            base_elo = LEAGUE_BASE_ELO.get(league, 1500.0)
            teams[code] = {
                "code": code,
                "name": name,
                "league": league,
                "elo": base_elo,
                "gf": [],
                "ga": [],
                "hgf": [], "hga": [],
                "agf": [], "aga": [],
                "res": [],
                "w": 0, "d": 0, "l": 0,
            }
        return teams[code]

    ordered = sorted(games.values(), key=lambda r: (r.get("date", ""), r.get("event_id", "")))
    for r in ordered:
        try:
            hg = int(r["home_goals"])
            ag = int(r["away_goals"])
        except (ValueError, TypeError, KeyError):
            continue
        league = r.get("league", "EPL")
        h_raw = r.get("home_code") or r.get("home_team", "")[:3].upper()
        a_raw = r.get("away_code") or r.get("away_team", "")[:3].upper()
        h_code = resolve_code(h_raw, r.get("home_team", h_raw), league)
        a_code = resolve_code(a_raw, r.get("away_team", a_raw), league)
        ht = ensure_team(h_code, r.get("home_team", h_code), league)
        at = ensure_team(a_code, r.get("away_team", a_code), league)

        # Elo 업데이트 (골득실 가중치 반영)
        exp_h = expected_score(ht["elo"], at["elo"], 55.0)
        act_h = 1.0 if hg > ag else (0.5 if hg == ag else 0.0)
        diff = abs(hg - ag)
        mult = 1.0 if diff <= 1 else (1.5 if diff == 2 else (1.75 + (diff - 3) * 0.125))
        delta = k_factor * mult * (act_h - exp_h)
        ht["elo"] += delta
        at["elo"] -= delta

        ht["gf"].append(hg); ht["ga"].append(ag)
        ht["hgf"].append(hg); ht["hga"].append(ag)
        at["gf"].append(ag); at["ga"].append(hg)
        at["agf"].append(ag); at["aga"].append(hg)
        if hg > ag:
            ht["w"] += 1; at["l"] += 1
            ht["res"].append("W"); at["res"].append("L")
        elif hg == ag:
            ht["d"] += 1; at["d"] += 1
            ht["res"].append("D"); at["res"].append("D")
        else:
            ht["l"] += 1; at["w"] += 1
            ht["res"].append("L"); at["res"].append("W")

        try:
            d_obj = datetime.strptime(str(r["date"])[:10], "%Y-%m-%d").date()
            recent_dates.setdefault(h_code, []).append(d_obj)
            recent_dates.setdefault(a_code, []).append(d_obj)
        except Exception:
            pass

    league_avg_goals = {lg: avg for lg, _, _, avg in LEAGUES}
    out = []
    for t in sorted(teams.values(), key=lambda x: x["elo"], reverse=True):
        n = max(1, len(t["gf"]))
        avg_g = league_avg_goals.get(t["league"], 2.70) / 2.0
        l10_gf = sum(t["gf"][-10:]) / max(1, len(t["gf"][-10:]))
        l10_ga = sum(t["ga"][-10:]) / max(1, len(t["ga"][-10:]))
        att = max(0.55, min(1.75, l10_gf / avg_g)) if t["gf"] else 1.0
        defn = max(0.55, min(1.75, l10_ga / avg_g)) if t["ga"] else 1.0
        # 홈/원정 분리 공수 지표 (표본이 적을 때 전체 지표로 스무딩)
        prior_w = 3.0
        h_n = len(t["hgf"])
        a_n = len(t["agf"])
        h_avg_gf = (sum(t["hgf"][-10:]) + prior_w * (att * avg_g)) / (min(h_n, 10) + prior_w) if h_n else att * avg_g
        h_avg_ga = (sum(t["hga"][-10:]) + prior_w * (defn * avg_g)) / (min(h_n, 10) + prior_w) if h_n else defn * avg_g
        a_avg_gf = (sum(t["agf"][-10:]) + prior_w * (att * avg_g)) / (min(a_n, 10) + prior_w) if a_n else att * avg_g
        a_avg_ga = (sum(t["aga"][-10:]) + prior_w * (defn * avg_g)) / (min(a_n, 10) + prior_w) if a_n else defn * avg_g
        home_att = max(0.55, min(1.80, h_avg_gf / avg_g))
        home_def = max(0.55, min(1.80, h_avg_ga / avg_g))
        away_att = max(0.55, min(1.80, a_avg_gf / avg_g))
        away_def = max(0.55, min(1.80, a_avg_ga / avg_g))
        out.append({
            "code": t["code"],
            "name": ko_team_name(t["name"]),
            "league": t["league"],
            "elo": round(t["elo"], 1),
            "att": round(att, 2),
            "home_att": round(home_att, 2),
            "home_def": round(home_def, 2),
            "away_att": round(away_att, 2),
            "away_def": round(away_def, 2),
            "def": round(defn, 2),
            "gf_pg": round(sum(t["gf"]) / n, 2),
            "ga_pg": round(sum(t["ga"]) / n, 2),
            "w": t["w"],
            "d": t["d"],
            "l": t["l"],
            "l5": "".join(t["res"][-5:]),
        })
    return out, recent_dates


def collect_live_data(days_back: int = 4, days_ahead: int = 3, bootstrap_days: int = 60) -> Tuple[Dict[str, dict], List[dict]]:
    games = load_existing_games()
    now_utc = datetime.now(timezone.utc)
    kst = timezone(timedelta(hours=9))
    upcoming: List[dict] = []
    seen_upcoming = set()

    lg_counts: Dict[str, int] = {}
    for g in games.values():
        lg_c = g.get("league", "")
        lg_counts[lg_c] = lg_counts.get(lg_c, 0) + 1

    # ESPN 축구 API는 dates=YYYYMMDD-YYYYMMDD 범위 요청을 HTTP 400으로 거절하므로,
    # 반드시 단일 날짜(YYYYMMDD) 단위로 병렬 수집합니다.
    bootstrap_dates = [(now_utc + timedelta(days=d_off)).strftime("%Y%m%d") for d_off in range(-bootstrap_days, 1)]
    daily_dates = [(now_utc + timedelta(days=d_off)).strftime("%Y%m%d") for d_off in range(-days_back, 1)]

    for lg_code, slug, _, _ in LEAGUES:
        cur_cnt = lg_counts.get(lg_code, 0)
        if cur_cnt < 40:
            print(f"      -> [{lg_code}] 표본 부족({cur_cnt}경기) · 최근 {bootstrap_days}일 단일날짜 병렬 보강 수집")
            target_dates = bootstrap_dates
        else:
            target_dates = daily_dates

        added_here = 0
        with ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(fetch_league_events, slug, d_str) for d_str in target_dates]
            for fut in as_completed(futs):
                for ev in (fut.result() or []):
                    st = ev.get("status", {}).get("type", {})
                    if not st.get("completed"):
                        continue
                    home, away = parse_event_competitors(ev)
                    if not home or not away:
                        continue
                    gid = f"{lg_code}_{ev.get('id')}"
                    if gid not in games:
                        added_here += 1
                    ht = home.get("team", {})
                    at = away.get("team", {})
                    games[gid] = {
                        "event_id": gid,
                        "date": str(ev.get("date", ""))[:10],
                        "league": lg_code,
                        "home_team": ht.get("shortDisplayName") or ht.get("displayName", ""),
                        "home_code": ht.get("abbreviation") or ht.get("name", "")[:3].upper(),
                        "away_team": at.get("shortDisplayName") or at.get("displayName", ""),
                        "away_code": at.get("abbreviation") or at.get("name", "")[:3].upper(),
                        "home_goals": int(float(home.get("score", 0))),
                        "away_goals": int(float(away.get("score", 0))),
                    }
        print(f"      -> [{lg_code}] 신규 {added_here}경기 추가 (기존 {cur_cnt}경기)")

        # 다가오는 경기 수집 (오늘~모레)
        for d_off in range(0, days_ahead + 1):
            d_str = (now_utc + timedelta(days=d_off)).strftime("%Y%m%d")
            for ev in fetch_league_events(slug, d_str):
                st = ev.get("status", {}).get("type", {})
                if st.get("completed"):
                    continue
                eid = f"{lg_code}_{ev.get('id')}"
                if eid in seen_upcoming:
                    continue
                seen_upcoming.add(eid)
                home, away = parse_event_competitors(ev)
                if not home or not away:
                    continue
                ht = home.get("team", {})
                at = away.get("team", {})
                time_kst = ""
                gdate_utc = None
                raw_date = ev.get("date", "")
                if raw_date:
                    try:
                        dt_utc = datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
                        time_kst = dt_utc.astimezone(kst).strftime("%m/%d %H:%M")
                        gdate_utc = dt_utc.date()
                    except Exception:
                        pass
                upcoming.append({
                    "league": lg_code,
                    "time_kst": time_kst,
                    "game_date": gdate_utc.isoformat() if gdate_utc else "",
                    "home_name": ht.get("shortDisplayName") or ht.get("displayName", ""),
                    "home_code": ht.get("abbreviation") or ht.get("name", "")[:3].upper(),
                    "away_name": at.get("shortDisplayName") or at.get("displayName", ""),
                    "away_code": at.get("abbreviation") or at.get("name", "")[:3].upper(),
                })

    upcoming.sort(key=lambda x: (x.get("time_kst", ""), x.get("league", "")))
    return games, upcoming


def attach_congestion_flags(upcoming: List[dict], recent_dates: Dict[str, List]) -> List[dict]:
    out = []
    for u in upcoming:
        gd_str = u.get("game_date", "")
        try:
            gd = datetime.strptime(gd_str, "%Y-%m-%d").date()
        except Exception:
            gd = datetime.now(timezone.utc).date()
        h_prev = [d for d in recent_dates.get(u["home_code"], []) if d < gd]
        a_prev = [d for d in recent_dates.get(u["away_code"], []) if d < gd]
        h_rest = (gd - h_prev[-1]).days if h_prev else None
        a_rest = (gd - a_prev[-1]).days if a_prev else None
        h_cong = h_rest is not None and h_rest <= 3
        a_cong = a_rest is not None and a_rest <= 3
        note_parts = []
        if h_cong:
            note_parts.append(f"{u['home_code']} 주중연전")
        if a_cong:
            note_parts.append(f"{u['away_code']} 주중연전")
        out.append({
            **u,
            "home_rest_days": h_rest,
            "away_rest_days": a_rest,
            "home_congestion": h_cong,
            "away_congestion": a_cong,
            "note": " · ".join(note_parts),
        })
    return out



TOTO14_JSON = DATA_DIR / "toto14_latest.json"

WISETOTO_TEAM_MAP: Dict[str, str] = {
    "카디프C": "카디프 시티", "밀월": "밀월", "포츠머스": "포츠머스", "왓포드": "왓포드",
    "프레스턴": "프레스턴", "더비카운": "더비 카운티", "웨스트햄": "웨스트햄", "노리치C": "노리치 시티",
    "울버햄튼": "울버햄프턴", "스완지C": "스완지 시티", "에버턴": "에버턴", "선덜랜드": "선덜랜드",
    "풀럼": "풀럼", "브라이턴": "브라이턴", "입스위치": "입스위치", "브렌트퍼": "브렌트퍼드",
    "토트넘": "토트넘", "본머스": "본머스", "헐시티": "헐시티", "리버풀": "리버풀",
    "뉴캐슬U": "뉴캐슬", "맨체스C": "맨시티", "코번트리": "코번트리", "첼시": "첼시",
    "맨체스U": "맨유", "노팅엄F": "노팅엄", "크리스털": "크리스털 팰리스", "아스널": "아스널",
    "애스턴빌": "애스턴 빌라", "리즈": "리즈", "사우샘프": "사우샘프턴", "레스터C": "레스터",
    "번리": "번리", "셰필드U": "셰필드 유나이티드", "미들즈브": "미들즈브러", "렉섬": "렉섬", "블랙번R": "블랙번", "퀸즈파크": "QPR", "리즈U": "리즈", "A빌라": "애스턴 빌라",
}

WISETOTO_LEAGUE_MAP: Dict[str, str] = {
    "EFL챔": "CHAMP", "EPL": "EPL", "라리가": "LALIGA", "세리에": "SERIE", "세리에A": "SERIE",
    "분데스": "BUNDES", "리그1": "LIGUE1", "UCL": "UCL", "UEL": "UEL",
    "K리그": "KLEAGUE", "K리그1": "KLEAGUE", "J리그": "JLEAGUE", "J1리그": "JLEAGUE",
}


def _norm_wisetoto_team(raw: str) -> str:
    s = re.sub(r"<[^>]+>", "", raw or "").strip()
    return WISETOTO_TEAM_MAP.get(s, s)


def _fetch_html(url: str, timeout: int = 12) -> str:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
            "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        for enc in ("utf-8", "cp949", "euc-kr"):
            try:
                return raw.decode(enc)
            except UnicodeDecodeError:
                continue
        return raw.decode("utf-8", errors="ignore")


def fetch_latest_toto14() -> Optional[dict]:
    """와이즈토토 공개 회차 페이지에서 최신 축구토토 승무패 14경기 수집 (실패 시 기존 파일 유지)."""
    base_url = "https://www.wisetoto.com/index.htm?tab_type=toto&game_type=sc&game_category=sc1"
    try:
        html = _fetch_html(base_url)
    except Exception as exc:
        print(f"      [승무패] 회차 목록 접속 실패: {exc}")
        return None

    m_round = re.search(r"축구토토\s*승무패\s*(\d+)회차\s*발매중", html)
    if not m_round:
        m_round = re.search(r"(\d+)회차\s*발매중", html)
    if not m_round:
        print("      [승무패] 발매중 회차 번호를 찾지 못했습니다.")
        return None

    round_no = m_round.group(1)
    year = datetime.now(timezone.utc).year
    round_url = f"https://www.wisetoto.com/index.htm?tab_type=toto&game_type=sc&game_category=sc1&game_year={year}&game_round={round_no}"
    try:
        r_html = _fetch_html(round_url)
    except Exception as exc:
        print(f"      [승무패] {round_no}회차 상세 접속 실패: {exc}")
        return None

    m_period = re.search(r"발매기간\s*:\s*([0-9\-\s:~]+)", r_html)
    period = m_period.group(1).strip() if m_period else ""

    text = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", r_html, flags=re.S | re.I)
    text = re.sub(r"<[^>]+>", "\n", text)
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in text.splitlines() if ln.strip()]

    games: List[dict] = []
    seen = set()
    for i in range(len(lines) - 5):
        if lines[i].isdigit():
            no = int(lines[i])
            if 1 <= no <= 14 and no not in seen:
                window = lines[i + 1 : i + 8]
                if ":" in window:
                    colon_idx = window.index(":")
                    if colon_idx >= 2 and colon_idx + 1 < len(window):
                        home_raw = window[colon_idx - 1]
                        away_raw = window[colon_idx + 1]
                        lg_raw = window[colon_idx - 2] if colon_idx >= 2 else ""
                        dt_raw = window[0] if re.search(r"\d{2}\.\d{2}", window[0]) else ""
                        lg = WISETOTO_LEAGUE_MAP.get(lg_raw, lg_raw if len(lg_raw) <= 8 else "ETC")
                        games.append({
                            "idx": no,
                            "time_kst": dt_raw,
                            "league": lg,
                            "home": _norm_wisetoto_team(home_raw),
                            "away": _norm_wisetoto_team(away_raw),
                            "hc": "",
                            "ac": "",
                            "picks": ["W"],
                        })
                        seen.add(no)

    if len(games) < 14:
        print(f"      [승무패] {round_no}회차 파싱 부족 ({len(games)}/14경기) — 기존 파일 유지")
        return None

    games.sort(key=lambda g: g["idx"])
    return {
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "round": f"{round_no}회차",
        "period": period,
        "games": games[:14],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="축구 프로토 자동화 파이프라인")
    parser.add_argument("--demo", action="store_true", help="외부 API 호출 없이 로컬 테스트")
    args = parser.parse_args()

    ensure_data_dir()

    if args.demo:
        print("[데모] 샘플 경기 데이터로 레이팅 계산 테스트")
        games = {
            "EPL_1": {"event_id": "EPL_1", "date": "2026-12-20", "league": "EPL", "home_team": "Arsenal", "home_code": "ARS", "away_team": "Chelsea", "away_code": "CHE", "home_goals": 2, "away_goals": 1},
            "EPL_2": {"event_id": "EPL_2", "date": "2026-12-22", "league": "EPL", "home_team": "Liverpool", "home_code": "LIV", "away_team": "Arsenal", "away_code": "ARS", "home_goals": 1, "away_goals": 1},
        }
        upcoming: List[dict] = []
    else:
        print(f"[1/3] ESPN 공개 API로 {len(LEAGUES)}개 대회 최근 결과·다가오는 경기 수집 중...")
        games, upcoming = collect_live_data(days_back=4, days_ahead=3, bootstrap_days=60)
        save_games(games)
        print(f"      -> 누적 {len(games)}경기 저장, 예정 {len(upcoming)}경기 확보")

    print("[2/3] Elo·공격/수비 강도·L5 폼 계산 중...")
    teams_out, recent_dates = compute_ratings(games)
    upcoming_with_flags = attach_congestion_flags(upcoming, recent_dates)

    payload = {
        "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "games_count": len(games),
        "leagues": [lg for lg, _, _, _ in LEAGUES],
        "teams": teams_out,
        "upcoming_games": upcoming_with_flags[:40],
    }

    RATINGS_JSON.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[3/3] 완료! {RATINGS_JSON} 저장 ({len(teams_out)}개 팀)")

    if not args.demo:
        print("[+] 최신 축구토토 승무패 14경기 자동 수집 시도 중...")
        toto14 = fetch_latest_toto14()
        if toto14:
            TOTO14_JSON.write_text(json.dumps(toto14, ensure_ascii=False, indent=2), encoding="utf-8")
            print(f"      -> {TOTO14_JSON} 저장 ({toto14['round']} · {len(toto14['games'])}경기)")


if __name__ == "__main__":
    main()
