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
import math
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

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

ESPN_SCOREBOARD = "https://site.api.espn.com/apis/site/v2/sports/soccer/{slug}/scoreboard?dates={dates}"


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

    def ensure_team(code: str, name: str, league: str) -> dict:
        if code not in teams:
            teams[code] = {
                "code": code,
                "name": name,
                "league": league,
                "elo": 1500.0,
                "gf": [],
                "ga": [],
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
        h_code = r.get("home_code") or r.get("home_team", "")[:3].upper()
        a_code = r.get("away_code") or r.get("away_team", "")[:3].upper()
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
        at["gf"].append(ag); at["ga"].append(hg)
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
        out.append({
            "code": t["code"],
            "name": t["name"],
            "league": t["league"],
            "elo": round(t["elo"], 1),
            "att": round(att, 2),
            "def": round(defn, 2),
            "gf_pg": round(sum(t["gf"]) / n, 2),
            "ga_pg": round(sum(t["ga"]) / n, 2),
            "w": t["w"],
            "d": t["d"],
            "l": t["l"],
            "l5": "".join(t["res"][-5:]),
        })
    return out, recent_dates


def collect_live_data(days_back: int = 3, days_ahead: int = 2) -> Tuple[Dict[str, dict], List[dict]]:
    games = load_existing_games()
    now_utc = datetime.now(timezone.utc)
    kst = timezone(timedelta(hours=9))
    upcoming: List[dict] = []
    seen_upcoming = set()

    for lg_code, slug, _, _ in LEAGUES:
        # 최근 결과 수집
        for d_off in range(-days_back, 1):
            d_str = (now_utc + timedelta(days=d_off)).strftime("%Y%m%d")
            for ev in fetch_league_events(slug, d_str):
                st = ev.get("status", {}).get("type", {})
                if not st.get("completed"):
                    continue
                home, away = parse_event_competitors(ev)
                if not home or not away:
                    continue
                gid = f"{lg_code}_{ev.get('id')}"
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
        print("[1/3] ESPN 공개 API로 9개 대회 최근 결과·다가오는 경기 수집 중...")
        games, upcoming = collect_live_data(days_back=4, days_ahead=2)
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


if __name__ == "__main__":
    main()
