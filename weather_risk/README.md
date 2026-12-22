# Weather Risk: safe working hours for construction sites

**Business question:** which hours over the next days are unsafe for outdoor work in each Saudi city, and why?

**Who benefits:** contractors planning shifts, crane work and concrete pours.

Cities: Riyadh, Jeddah, Dammam, Madinah, Abha.

## Pipeline

```mermaid
flowchart LR
    API["Open-Meteo API"] --> LAND["Raw JSON Lines<br/>one file per fetch"]
    LAND -->|Structured Streaming| BRONZE[("Bronze")]
    BRONZE --> SILVER[("Silver<br/>city, hour, fetch")]
    BRONZE --> QUAR[("Quarantine<br/>record and reason")]
    SILVER --> RISK[("Gold<br/>hourly risk")]
    RISK --> PLAN[("Gold<br/>daily plan")]
    SILVER --> ACC[("Gold<br/>forecast accuracy")]
```

- Every fetch is kept, so an old forecast can be compared with what the model later estimated.
- Bronze loads each landing file once. The other tables are rebuilt from Bronze, so a rerun is safe.

## Risk rules

| Signal | CAUTION | STOP | Basis |
|---|---|---|---|
| Heat index | 41 °C | 54 °C | US National Weather Service danger bands |
| Wind gusts | 36 km/h | 50 km/h | **Assumption**, depends on the equipment |
| Visibility | under 1000 m | under 200 m | **Assumption** |
| Midday work ban | | 12:00 to 15:00, 15 June to 15 September | Saudi labour rule; confirm the dates each year |

All rules are in `config.py`. Have a site-safety expert approve them before real use.

## Run

Needs Python 3 and Java 17 or 21. From this folder:

```bash
pip install -r requirements.txt
```

```bash
python run.py
```

```bash
python -m pytest
```

Each `run.py` makes one API call. `python run.py --no-fetch` rebuilds from files already landed. Output goes to `data/`, which git ignores. Open `data/dashboard.html` in a browser for the Arabic dashboard.

## Scheduled fetch

`.github/workflows/weather-fetch.yml` fetches every 3 hours and commits the raw file to the `weather-data` branch, under `landing/`. It starts once the workflow is on `main`. On other branches it only tests the fetch and saves nothing.

To build the tables from the collected files, clone that branch as the `data` folder (move any existing `data` folder away first):

```bash
git clone --single-branch -b weather-data https://github.com/Ghazisa/SDAIA_Data_Engineering_Project.git data
```

```bash
python run.py --no-fetch
```

Later, get the new files and run the build again:

```bash
git -C data pull
```

## Limitations

- The weather comes from models, not station readings. "Forecast accuracy" compares a forecast with a later model estimate, not with a measurement. It stays empty until fetches are at least an hour or so apart.
- Dust is not measured directly; low visibility is only a partial sign of it.
- The free Open-Meteo API is for non-commercial use. A commercial product needs a paid plan.
- GitHub can start scheduled runs late or skip one, so gaps between fetches vary. A failed run shows in the Actions tab.
- Only raw files are collected on schedule. The tables and dashboard are still built by hand.
- Data from the Saudi open data portal is not connected yet.

Weather data by [Open-Meteo.com](https://open-meteo.com/), CC BY 4.0.
