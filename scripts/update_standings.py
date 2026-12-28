#!/usr/bin/env python3
"""
Updates season standings and the shared driver career snapshot after each race.

Career totals are the previous-season snapshot plus results accumulated in the current season.
"""

import argparse
import json
from pathlib import Path

ROOT           = Path(__file__).parent.parent
STANDINGS_FILE = ROOT / "f1_2026_standings.json"
RESULTS_FILE   = ROOT / "f1_2026_results.json"
DRIVER_PROFILES_FILE = ROOT / "drivers.json"

# Verified from Jolpica (paginated), includes through end of 2025.
# Only update these at the start of a new season.
PRE_2026 = {
    "russell":    {"wins": 5,   "races": 152, "podiums": 24,  "top10": 86,  "championships": 0, "seasons": 7},
    "antonelli":  {"wins": 0,   "races": 24,  "podiums": 3,   "top10": 14,  "championships": 0, "seasons": 1},
    "leclerc":    {"wins": 8,   "races": 173, "podiums": 50,  "top10": 132, "championships": 0, "seasons": 8},
    "hamilton":   {"wins": 105, "races": 380, "podiums": 202, "top10": 331, "championships": 7, "seasons": 19},
    "bearman":    {"wins": 0,   "races": 27,  "podiums": 0,   "top10": 11,  "championships": 0, "seasons": 1},
    "norris":     {"wins": 11,  "races": 152, "podiums": 44,  "top10": 121, "championships": 1, "seasons": 7},
    "gasly":      {"wins": 1,   "races": 178, "podiums": 5,   "top10": 75,  "championships": 0, "seasons": 9},
    "verstappen": {"wins": 71,  "races": 233, "podiums": 127, "top10": 195, "championships": 4, "seasons": 11},
    "lawson":     {"wins": 0,   "races": 35,  "podiums": 0,   "top10": 10,  "championships": 0, "seasons": 3},
    "lindblad":   {"wins": 0,   "races": 0,   "podiums": 0,   "top10": 0,   "championships": 0, "seasons": 0},
    "hadjar":     {"wins": 0,   "races": 24,  "podiums": 1,   "top10": 10,  "championships": 0, "seasons": 1},
    "piastri":    {"wins": 9,   "races": 70,  "podiums": 26,  "top10": 56,  "championships": 0, "seasons": 3},
    "sainz":      {"wins": 4,   "races": 232, "podiums": 29,  "top10": 149, "championships": 0, "seasons": 11},
    "bortoleto":  {"wins": 0,   "races": 24,  "podiums": 0,   "top10": 5,   "championships": 0, "seasons": 1},
    "colapinto":  {"wins": 0,   "races": 27,  "podiums": 0,   "top10": 2,   "championships": 0, "seasons": 2},
    "ocon":       {"wins": 1,   "races": 180, "podiums": 4,   "top10": 94,  "championships": 0, "seasons": 10},
    "hulkenberg": {"wins": 0,   "races": 254, "podiums": 1,   "top10": 117, "championships": 0, "seasons": 13},
    "albon":      {"wins": 0,   "races": 129, "podiums": 2,   "top10": 50,  "championships": 0, "seasons": 6},
    "bottas":     {"wins": 10,  "races": 247, "podiums": 67,  "top10": 145, "championships": 0, "seasons": 13},
    "perez":      {"wins": 6,   "races": 283, "podiums": 39,  "top10": 186, "championships": 0, "seasons": 15},
    "alonso":     {"wins": 32,  "races": 428, "podiums": 106, "top10": 281, "championships": 2, "seasons": 21},
    "stroll":     {"wins": 0,   "races": 191, "podiums": 3,   "top10": 66,  "championships": 0, "seasons": 9},
}

# Confirmed World Championship winners, keyed by season. Update after each
# title is officially awarded; totals are carried forward by season_baseline().
CHAMPIONS_BY_SEASON = {2026: {"antonelli"}}


def ensure_result_drivers(standings: dict, results: dict) -> bool:
    """Add drivers first seen in a race to the season standings.

    This keeps mid-season replacements visible without requiring a code or
    JSON seed change before the next results update.
    """
    known = {d.get("driver_id") for d in standings["driver_standings"]}
    profiles = {}
    if DRIVER_PROFILES_FILE.exists():
        data = json.loads(DRIVER_PROFILES_FILE.read_text(encoding="utf-8"))
        profiles.update({d["driver_id"]: d for d in data.get("drivers", []) if d.get("driver_id")})
    # Reserve drivers may appear before they have a standing or a grid entry.
    # Keep their identity separate from the team they represent in each race.
    profiles.setdefault("hirakawa", {"nationality": "Japanese", "debut_year": 2026})
    profiles.setdefault("tsunoda", {"nationality": "Japanese", "debut_year": 2021})
    season = standings.get("season")
    for path in (ROOT / f"f1_{season - 1}_standings.json" if isinstance(season, int) else None,
                 ROOT / f"f1_{season}_grid.json"):
        if path and path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            for d in data.get("driver_standings", []):
                profiles[d["driver_id"]] = d
            for team in data.get("teams", []):
                for d in team.get("drivers", []):
                    profiles[d["driver_id"]] = d
    added = False
    teams = {c.get("team_id") for c in standings["constructor_standings"]}
    for race in sorted(results.get("races", []), key=lambda r: r["round"]):
        entries = (race.get("race_results") or []) + (race.get("sprint_results") or [])
        for entry in entries:
            tid = entry.get("team_id")
            if tid and tid not in teams:
                standings["constructor_standings"].append({
                    "position": 0, "team_id": tid,
                    "team_name": entry.get("team_name", tid), "points": 0, "wins": 0,
                })
                teams.add(tid)
                added = True
            did = entry.get("driver_id")
            if not did or did in known:
                continue
            standings["driver_standings"].append({
                "position": 0,
                "driver_id": did,
                "driver_code": entry.get("driver_code", ""),
                "driver_name": entry.get("driver_name", did.title()),
                "team_id": entry.get("team_id", "unknown"),
                "team_name": entry.get("team_name", "Unknown"),
                "nationality": "",
                "points": 0,
                "wins": 0,
                "debut_year": 0,
                "career_wins": 0,
                "career_championships": 0,
                "career_seasons": 0,
                "h2h_teammate_id": "",
                "h2h_teammate_code": "",
                "h2h_driver_ahead": 0,
                "h2h_teammate_ahead": 0,
                "career_races": 0,
                "career_podiums": 0,
                "career_top10s": 0,
                "headshot": None,
            })
            profile = profiles.get(did, {})
            for key in ("nationality", "debut_year", "headshot"):
                if profile.get(key) is not None:
                    standings["driver_standings"][-1][key] = profile[key]
            # Preserve the shared career snapshot for drivers returning after a gap.
            for key in ("career_wins", "career_championships", "career_seasons", "career_races", "career_podiums", "career_top10s"):
                if profile.get(key) is not None:
                    standings["driver_standings"][-1][key] = profile[key]
            known.add(did)
            added = True
    return added


def season_baseline(season):
    """Freeze career totals at the previous season's published snapshot."""
    if season == 2026:
        return PRE_2026
    previous = ROOT / f"f1_{season - 1}_standings.json"
    if not previous.exists():
        return {}
    baseline = {
        d["driver_id"]: {
            "wins": d.get("career_wins", 0), "races": d.get("career_races", 0),
            "podiums": d.get("career_podiums", 0), "top10": d.get("career_top10s", 0),
            "championships": d.get("career_championships", 0),
            "seasons": d.get("career_seasons", 0),
        } for d in json.loads(previous.read_text(encoding="utf-8"))["driver_standings"]
    }
    # Keep career totals for returning/replacement drivers from the shared file
    # even when an earlier season standings snapshot omitted them.
    if DRIVER_PROFILES_FILE.exists():
        profiles = json.loads(DRIVER_PROFILES_FILE.read_text(encoding="utf-8")).get("drivers", [])
        for d in profiles:
            did = d.get("driver_id")
            if did and did not in baseline:
                baseline[did] = {
                    "wins": d.get("career_wins", 0), "races": d.get("career_races", 0),
                    "podiums": d.get("career_podiums", 0), "top10": d.get("career_top10s", 0),
                    "championships": d.get("career_championships", 0),
                    "seasons": d.get("career_seasons", 0),
                }
    return baseline


def compute_season_stats(results_data: dict) -> dict:
    """Count Grand Prix starts, podiums, and top-10s from race results."""
    stats: dict[str, dict] = {}

    for race in results_data["races"]:
        race_results   = race.get("race_results")   or []

        for entry in race_results:
            did = entry["driver_id"]
            if did not in stats:
                stats[did] = {"races": 0, "podiums": 0, "top10": 0}
            stats[did]["races"] += 1

            # Driver career details use Grand Prix results. Sprint statistics
            # contribute to season points but remain separate from these fields.
            pos = entry.get("position", 99)
            if entry.get("status") == "Finished":
                if pos <= 3:
                    stats[did]["podiums"] += 1
                if pos <= 10:
                    stats[did]["top10"] += 1

    return stats


def compute_season_points(results_data: dict) -> dict[str, int]:
    """Sum points per driver from all race + sprint results."""
    points: dict[str, int] = {}
    for race in results_data["races"]:
        for entry in (race.get("race_results") or []) + (race.get("sprint_results") or []):
            did = entry["driver_id"]
            points[did] = points.get(did, 0) + entry.get("points", 0)
    return points


def compute_race_wins(results_data: dict) -> dict[str, int]:
    """Count race wins only (not sprint wins) per driver."""
    wins: dict[str, int] = {}
    for race in results_data["races"]:
        for entry in (race.get("race_results") or []):
            if entry.get("position") == 1 and entry.get("status") == "Finished":
                did = entry["driver_id"]
                wins[did] = wins.get(did, 0) + 1
    return wins


def compute_h2h(results_data: dict, standings: dict) -> dict[str, int]:
    """
    Count how many races each driver finished ahead of their teammate (race only, not sprint).
    Returns {driver_id: races_finished_ahead}.
    """
    ahead_count: dict[str, int] = {d["driver_id"]: 0 for d in standings["driver_standings"]}
    teammate_map = {d["driver_id"]: d.get("h2h_teammate_id")
                    for d in standings["driver_standings"]}
    for race in results_data["races"]:
        entries = race.get("race_results") or []
        for i, a in enumerate(entries):
            for b in entries[i + 1:]:
                if not a.get("team_id") or a["team_id"] != b.get("team_id"):
                    continue
                x, y = a["driver_id"], b["driver_id"]
                if teammate_map.get(x) != y and teammate_map.get(y) != x:
                    continue
                if a.get("position", 999) < b.get("position", 999):
                    if teammate_map.get(x) == y:
                        ahead_count[x] = ahead_count.get(x, 0) + 1
                elif b.get("position", 999) < a.get("position", 999):
                    if teammate_map.get(y) == x:
                        ahead_count[y] = ahead_count.get(y, 0) + 1
    return ahead_count


def teammate_pair_counts(results_data):
    """Count race finishes for each pair only while they share a team."""
    counts = {}
    for race in results_data["races"]:
        entries = race.get("race_results") or []
        for i, a in enumerate(entries):
            for b in entries[i + 1:]:
                if not a.get("team_id") or a["team_id"] != b.get("team_id"):
                    continue
                x, y = a["driver_id"], b["driver_id"]
                pair = counts.setdefault(tuple(sorted((x, y))), {})
                if a.get("position", 999) < b.get("position", 999):
                    pair[x] = pair.get(x, 0) + 1
                elif b.get("position", 999) < a.get("position", 999):
                    pair[y] = pair.get(y, 0) + 1
    return counts


def compute_position_counts(results_data: dict) -> dict[str, list[int]]:
    """
    Returns {driver_id: [count_p1, count_p2, ..., count_p20]} from race results only.
    Used as tiebreaker when drivers have equal points (F1 rules: most wins, then most 2nds, etc.).
    """
    counts: dict[str, list[int]] = {}
    for race in results_data["races"]:
        for entry in (race.get("race_results") or []):
            did = entry["driver_id"]
            if did not in counts:
                counts[did] = [0] * 20
            pos = entry.get("position")
            if isinstance(pos, int) and 1 <= pos <= 20:
                counts[did][pos - 1] += 1
    return counts


def compute_constructor_stats(results_data: dict) -> tuple[dict, dict]:
    """
    Returns (team_points, team_wins).
    Points include race + sprint. Wins are race only.
    """
    team_points: dict[str, int] = {}
    team_wins:   dict[str, int] = {}

    for race in results_data["races"]:
        for entry in (race.get("race_results") or []) + (race.get("sprint_results") or []):
            tid = entry["team_id"]
            team_points[tid] = team_points.get(tid, 0) + entry.get("points", 0)

        for entry in (race.get("race_results") or []):
            if entry.get("position") == 1 and entry.get("status") == "Finished":
                tid = entry["team_id"]
                team_wins[tid] = team_wins.get(tid, 0) + 1

    return team_points, team_wins


def update_driver_profiles(standings: dict) -> bool:
    """Upsert season-independent profile/career records without changing legacy files."""
    if DRIVER_PROFILES_FILE.exists():
        data = json.loads(DRIVER_PROFILES_FILE.read_text(encoding="utf-8"))
    else:
        data = {"last_updated": None, "drivers": []}
    profiles = {d["driver_id"]: d for d in data.get("drivers", []) if d.get("driver_id")}
    changed = False
    for driver in standings.get("driver_standings", []):
        did = driver.get("driver_id")
        if not did:
            continue
        profile = profiles.setdefault(did, {"driver_id": did})
        for key in ("driver_code", "driver_name", "nationality", "debut_year", "headshot",
                    "career_wins", "career_championships", "career_seasons", "career_races",
                    "career_podiums", "career_top10s"):
            value = driver.get(key)
            if value is not None and profile.get(key) != value:
                profile[key] = value
                changed = True
    ordered = sorted(profiles.values(), key=lambda d: (d.get("driver_name", "").casefold(), d["driver_id"]))
    if data.get("drivers") != ordered:
        data["drivers"] = ordered
        changed = True
    stamp = standings.get("last_updated")
    if stamp and data.get("last_updated") != stamp:
        data["last_updated"] = stamp
        changed = True
    if changed:
        DRIVER_PROFILES_FILE.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return changed


def main():
    standings = json.loads(STANDINGS_FILE.read_text(encoding="utf-8"))
    season_year = standings["season"]
    results   = json.loads(RESULTS_FILE.read_text(encoding="utf-8"))
    # Keep cancelled session records in the archive, but never award points
    # from an event that the calendar has marked cancelled.
    results["races"] = [r for r in results["races"] if not r.get("cancelled")]

    changed = ensure_result_drivers(standings, results)
    baseline = season_baseline(season_year)
    drivers_by_id = {d["driver_id"]: d for d in standings["driver_standings"]}
    # Preserve the team recorded on every result; only the profile's current
    # team and most recent teammate change when a driver moves.
    for race in sorted(results["races"], key=lambda r: r["round"]):
        entries = race.get("race_results") or race.get("sprint_results") or []
        for entry in entries:
            drv = drivers_by_id.get(entry["driver_id"])
            if not drv:
                continue
            for key in ("team_id", "team_name"):
                if entry.get(key) and drv.get(key) != entry[key]:
                    drv[key] = entry[key]
                    changed = True
            mates = [e for e in entries if e.get("team_id") == entry.get("team_id")
                     and e["driver_id"] != entry["driver_id"]]
            mate = mates[0] if mates else {}
            for key, value in (("h2h_teammate_id", mate.get("driver_id", "")),
                               ("h2h_teammate_code", mate.get("driver_code", ""))):
                if drv.get(key) != value:
                    drv[key] = value
                    changed = True

    season        = compute_season_stats(results)
    season_points = compute_season_points(results)
    race_wins     = compute_race_wins(results)
    pair_counts   = teammate_pair_counts(results)
    pos_counts    = compute_position_counts(results)
    # Keep the visible standings timestamp aligned with the result feed that
    # supplied its driver and constructor statistics.
    results_updated = results.get("last_updated")
    if results_updated and standings.get("last_updated") != results_updated:
        standings["last_updated"] = results_updated
        changed = True

    # --- after_round / after_race ---
    completed = [r for r in results["races"] if r.get("race_results") is not None]
    if completed:
        last = max(completed, key=lambda r: r["round"])
        if standings.get("after_round") != last["round"]:
            standings["after_round"] = last["round"]
            changed = True
        if standings.get("after_race") != last["grand_prix"]:
            standings["after_race"] = last["grand_prix"]
            changed = True

    # --- Driver standings ---
    for drv in standings["driver_standings"]:
        did = drv["driver_id"]
        pre = baseline.get(did, {"wins": 0, "races": 0, "podiums": 0, "top10": 0, "championships": 0, "seasons": 0})
        s   = season.get(did, {"races": 0, "podiums": 0, "top10": 0})

        updates = {
            "points":         season_points.get(did, 0),
            "wins":           race_wins.get(did, 0),
            "career_wins":    pre["wins"]    + race_wins.get(did, 0),
            "career_races":   pre["races"]   + s["races"],
            "career_podiums": pre["podiums"] + s["podiums"],
            "career_top10s":  pre["top10"]   + s["top10"],
            "career_championships": pre["championships"] + (1 if did in CHAMPIONS_BY_SEASON.get(season_year, set()) else 0),
            "career_seasons": pre["seasons"] + (1 if s["races"] else 0),
        }
        for key, val in updates.items():
            if drv.get(key) != val:
                drv[key] = val
                changed = True

        # H2H vs teammate
        teammate_id         = drv.get("h2h_teammate_id", "")
        pair = pair_counts.get(tuple(sorted((did, teammate_id))), {})
        new_driver_ahead    = pair.get(did, 0)
        new_teammate_ahead  = pair.get(teammate_id, 0)
        if drv.get("h2h_driver_ahead") != new_driver_ahead:
            drv["h2h_driver_ahead"] = new_driver_ahead
            changed = True
        if drv.get("h2h_teammate_ahead") != new_teammate_ahead:
            drv["h2h_teammate_ahead"] = new_teammate_ahead
            changed = True

        # Remove legacy season_wins field if present
        if "season_wins" in drv:
            del drv["season_wins"]
            changed = True

    # Re-sort drivers by points desc, tiebreaker: most wins, then most 2nds, etc. (F1 rules)
    standings["driver_standings"].sort(
        key=lambda d: (d["points"], pos_counts.get(d["driver_id"], [0] * 20)),
        reverse=True,
    )
    for i, drv in enumerate(standings["driver_standings"], start=1):
        if drv.get("position") != i:
            drv["position"] = i
            changed = True

    # --- Constructor standings ---
    team_points, team_wins = compute_constructor_stats(results)
    for con in standings["constructor_standings"]:
        tid = con["team_id"]
        new_pts  = team_points.get(tid, 0)
        new_wins = team_wins.get(tid, 0)
        if con.get("points") != new_pts:
            con["points"] = new_pts
            changed = True
        if con.get("wins") != new_wins:
            con["wins"] = new_wins
            changed = True

    # Build per-team position count (sum of both drivers) for tiebreaker
    team_pos_counts: dict[str, list[int]] = {}
    for race in results["races"]:
        for entry in race.get("race_results") or []:
            tid, pos = entry.get("team_id"), entry.get("position")
            if tid and isinstance(pos, int) and 1 <= pos <= 20:
                team_pos_counts.setdefault(tid, [0] * 20)[pos - 1] += 1

    standings["constructor_standings"].sort(
        key=lambda c: (c["points"], team_pos_counts.get(c["team_id"], [0] * 20)),
        reverse=True,
    )
    for i, con in enumerate(standings["constructor_standings"], start=1):
        if con.get("position") != i:
            con["position"] = i
            changed = True

    profiles_changed = update_driver_profiles(standings)
    if changed:
        STANDINGS_FILE.write_text(
            json.dumps(standings, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        print(f"Updated {STANDINGS_FILE}")
    if profiles_changed:
        print(f"Updated {DRIVER_PROFILES_FILE}")
    if not changed and not profiles_changed:
        print("No changes needed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--season", type=int, default=2026)
    args = parser.parse_args()
    STANDINGS_FILE = ROOT / f"f1_{args.season}_standings.json"
    RESULTS_FILE = ROOT / f"f1_{args.season}_results.json"
    DRIVER_PROFILES_FILE = ROOT / "drivers.json"
    main()
