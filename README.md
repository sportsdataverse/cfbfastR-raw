# **cfbfastR-raw** <a href='https://cfbfastR.sportsdataverse.org/'><img alt="cfbfastR hex logo" src='https://raw.githubusercontent.com/sportsdataverse/cfbfastR/main/logo.png' align="right" width="20%" min-width="100px"/></a>

**ESPN college football schedules, raw games, processed games and box scores, 2002 to 2023.**

<!-- badges: start -->

[![data trigger](https://img.shields.io/github/actions/workflow/status/sportsdataverse/cfbfastR-raw/cfbfastR_data_trigger.yaml?branch=main&label=data%20trigger&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/cfbfastR-raw/actions/workflows/cfbfastR_data_trigger.yaml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/cfbfastR-raw/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/cfbfastR-raw?style=for-the-badge)](https://github.com/sportsdataverse/cfbfastR-raw/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/cfbfastR-raw?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/cfbfastR-raw)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

This repository holds ESPN college football games as JSON, with a season schedule for each year. It is the older store:
its games stop with the 2022 season. The current one, updated every day in season, is
[cfbfastR-cfb-raw](https://github.com/sportsdataverse/cfbfastR-cfb-raw).

To use play-by-play, ratings or box scores, load the published files with
[cfbfastR](https://github.com/sportsdataverse/cfbfastR) instead. This repository is for reading the games as they were
collected.

## **Pipeline diagram**

```mermaid
flowchart LR
    E[ESPN] --> S[scrape_cfb_schedules.py]
    E --> J[scrape_cfb_json.py]
    S --> C[cfb/schedules/]
    C --> J
    J --> R[cfb/json/raw/]
    J --> F[cfb/json/final/]
    F -.->|only when switched on| D[cfbfastR-data]
```

## **What it produces**

| Dataset | Path | Seasons |
|---|---|---|
| ESPN's answer for each game | `cfb/json/raw/{game_id}.json` | 2004-2022 |
| The same game, processed: plays, drives, win probability, box score | `cfb/json/final/{game_id}.json` | 2004-2022 |
| Season schedules | `cfb/schedules/{rds,parquet,csv}/cfb_schedule_{year}.*` | 2002-2023 |
| All schedules in one file | `cfb/cfb_schedule_master.parquet` | 2002-2023 |
| Play-by-play by season | `cfb/pbp/parquet/play_by_play_{year}.parquet` | 2004-2021 |
| Team and player box scores | `cfb/team_box/`, `cfb/player_box/` | 2004-2021 |

- Game ids are ESPN's.
- Almost every scheduled game from 2004 to 2022 has a processed file, except in 2011, where 487 of 918 do.
- There are no games for 2002, 2003 or 2023, only schedules.
- `models/` holds the expected points and win probability models that these files were made with. They are old
  versions, so do not use them for new work.

## **Usage**

### **Read a saved game**

```python
import requests

base = "https://raw.githubusercontent.com/sportsdataverse/cfbfastR-raw/main"
game = requests.get(f"{base}/cfb/json/final/401507088.json", timeout=60).json()

len(game["plays"])
# 174
sorted(game)[:4]
# ['advBoxScore', 'awayTeamId', 'boxScore', 'broadcasts']
```

### **Run the collection**

```sh
python3 python/scrape_cfb_schedules.py -s 2022 -e 2022
python3 python/scrape_cfb_json.py -s 2022 -e 2022
```

Both read live ESPN pages. They fetch every game again, whatever you pass to `-r`: the option is read in a way that
turns `false` into true.

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
cfbfastR-raw/
├── cfb/
│   ├── json/
│   ├── pbp/
│   ├── player_box/
│   ├── schedules/
│   └── team_box/
├── models/   # model artifacts, cards and the registry
├── python/   # Python pipeline stages, numbered in build order
│   ├── cfb_pbp_creation.py
│   ├── process_cfb_json.py
│   ├── scrape_cfb_json.py
│   └── scrape_cfb_schedules.py
└── scripts/   # bash drivers (the daily/weekly entry points)
    └── daily_cfb_scraper.sh
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

- [CLAUDE.md](CLAUDE.md): development guide.
- [CONTRIBUTING.md](CONTRIBUTING.md): how to propose a change.

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| _none yet_ | — | — |

<!-- END GENERATED: reports -->

## **Automation & status**

Nothing here runs on a schedule. The one workflow tells `cfbfastR-data` to rebuild, and only when someone starts it by
hand.

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![cfbfastR_data_trigger.yaml](https://github.com/sportsdataverse/cfbfastR-raw/actions/workflows/cfbfastR_data_trigger.yaml/badge.svg)](https://github.com/sportsdataverse/cfbfastR-raw/actions/workflows/cfbfastR_data_trigger.yaml) | on dispatch | no recent run |

<!-- END GENERATED: status -->

## **Consumers**

- [cfbfastR-data](https://github.com/sportsdataverse/cfbfastR-data): its `espn_cfb_01` to `espn_cfb_03` stages read the
  schedules and processed games. Those stages are off unless `RUN_ESPN_STAGES=1` is set.

Related repositories: [cfbfastR-cfb-raw](https://github.com/sportsdataverse/cfbfastR-cfb-raw) and
[cfbfastR-cfb-data](https://github.com/sportsdataverse/cfbfastR-cfb-data), the current pair.

## **Stage inventory**

| Script | What it does |
|---|---|
| `python/scrape_cfb_schedules.py` | Collects a season's schedule |
| `python/scrape_cfb_json.py` | Collects and processes each game |
| `python/process_cfb_json.py` | An older script that processed saved games for 2019 to 2021; its paths are fixed and no longer match |
| `python/cfb_pbp_creation.py` | An older season play-by-play builder. It reads `pbp_json_final/`, not the `cfb/json/final/` the collector writes, so it needs a repair before it can run |
| `scripts/daily_cfb_scraper.sh` | Runs the first two, then commits and pushes |

## **Maintainer setup**

```sh
pip install sportsdataverse pandas numpy pyarrow pyreadr tqdm
git status --short   # must print nothing
bash scripts/daily_cfb_scraper.sh -s 2022 -e 2022 -r true
```

The script stages everything in the working tree (`git add .`), so an unrelated edit or untracked file would be
published with the data: start from a clean checkout. It then pulls, collects, commits with the message `CFB Raw Updated (Start: 2022 End: 2022)` and **pushes the branch you
are on**, so run it from `main`. Other tools read the years out of that message, so keep its form.

## **The SportsDataverse**

`cfbfastR-raw` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It holds the older ESPN game files that `cfbfastR-data` can rebuild from.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/cfbfastR-raw.svg?color=eee&logo=github&style=for-the-badge&label=Star%20cfbfastR--raw&maxAge=2592000)](https://github.com/sportsdataverse/cfbfastR-raw)

## **Our Authors**

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{cfbfastR_raw,
  author = {Gilani, Saiem},
  title = {cfbfastR-raw: raw college football games for the SportsDataverse},
  url = {https://github.com/sportsdataverse/cfbfastR-raw},
  year = {2026}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
