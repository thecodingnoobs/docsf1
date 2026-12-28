# Season data

Each season has a schedule, results and standings file. An optional
`f1_YEAR_grid.json` supplies preseason driver profiles to the standings
updater. A grid is not a classification: standings are populated from actual
race and sprint results.

`drivers.json` is the season-independent driver profile and career snapshot,
keyed by stable `driver_id`. The updater refreshes it from the season standings
after every results update. Season standings keep their existing career fields
for older app versions; consumers can prefer `drivers.json` and fall back to
those fields when the shared file is unavailable.

The 2027 schedule follows the
[F1 calendar announcement](https://corp.formula1.com/2027-calendar-announced-with-10-sprint-events/).
Istanbul remains subject to FIA homologation. Session start times are null
until confirmed; enter confirmed UTC timestamps in the schedule when available.
Until then the fetcher waits until two days after the weekend and uses dates
to locate OpenF1 sessions. These lookup dates are never displayed as start times.
The [confirmed grid](https://www.formula1.com/en/latest/article/2027-f1-line-ups-confirmed-in-full-who-is-on-the-grid-for-next-season.4CSw0BzYUotJ459iJ8jEGX.4CSw0BzYUotJ459iJ8jEGX)
can change during the season.

The legacy `drs_zones` field remains available for older app versions.
Circuit level `straight_mode_zones` values apply only to the accompanying
`straight_mode_season` and `straight_mode_source`. Null means unknown and
zero means the event has no zones. Official F1 PNGs in `maps/` are used
for Portimão, Istanbul and Madrid.

The PNGs come from the circuit images on the official F1 race pages for
[Portugal](https://www.formula1.com/en/racing/2020/portugal),
[Türkiye](https://www.formula1.com/en/racing/2020/turkey) and
[Spain](https://www.formula1.com/en/racing/2026/spain).
They remain the property of their respective rights holders.

Each circuit also has an optional `map_dark` path to a transparent PNG.
The original `map_svg` field remains available for existing app versions.
After changing a circuit image, run `python3 scripts/generate_dark_maps.py`
with Pillow installed to regenerate the dark images.

Straight mode zone counts belong to an individual season event. Add
`straight_mode_zones` and `straight_mode_source` from the event's FIA
competition notes when confirmed. Null means unknown. Overtake activation
is a separate system and is not counted as straight mode.

Mark cancelled events with `cancelled: true`. The fetcher retains any archived
results but the standings updater excludes cancelled events. Keep round
identities stable; if a replacement event takes over a round, reconcile its
results explicitly before fetching. New drivers and teams are discovered from
session entries. Each result retains its own team, so points and constructor
countbacks stay with the team represented at that event.

The scheduled GitHub workflow uses the UTC year. Manual runs accept any year
that has both a results file and a standings file, and can optionally specify
rounds. The standings updater rolls forward career baselines from the previous
season and updates `drivers.json` after every results refresh. Add a new season
by adding its season files; no workflow year allowlist needs updating.
