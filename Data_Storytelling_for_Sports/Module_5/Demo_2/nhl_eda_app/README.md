# NHL Team Stats EDA (R / Shiny)

An interactive exploratory data analysis of 1917-18 to 2023-24 NHL team-season stats.
It cleans the raw file, summarises it, looks for trends, and lists data-driven observations.
The dashboard is styled for Data Punk Media: dark theme by default, with a light mode toggle.

## What is in this folder

| File | Purpose |
|---|---|
| `app.R` | Shiny user interface and server. Run this to start the app. |
| `helpers.R` | Cleaning, analysis and observation functions. No Shiny code, so it can be tested alone. |
| `www/data_punk_mascot.png` | Data Punk Media mascot logo shown in the top bar. Shiny serves everything in `www/` automatically. |
| `README.md` | This file. |

The app reads `cleaned_historical_team_data.csv` from the parent folder (Demo_2). Keep the app folder next to that file.

## Run it locally

1. Install R (4.1 or later) and optionally RStudio.
2. Install the packages once, from an R console:

   ```r
   install.packages(c("shiny", "dplyr", "readr", "ggplot2", "DT", "scales"))
   ```

3. Start the app. Either option works:

   ```r
   # From the Demo_2 folder:
   shiny::runApp("nhl_eda_app")

   # Or from inside nhl_eda_app:
   shiny::runApp()
   ```

   In RStudio, open `app.R` and click **Run App**.

The app opens in your browser. It cleans the data on startup, so there is nothing to run first.

The page loads the Teko and Roboto fonts from Google Fonts, so an internet connection is needed for the intended look. Without one, the app still works and falls back to system fonts.

### Theme

- The app opens in dark mode.
- Click **Light mode** in the top bar to switch. The button then reads **Dark mode** to switch back.
- Colours for the charts and tables change with the theme.

### If the data file is in another place

Set the environment variable `NHL_DATA_PATH` to the full path of the CSV before starting the app:

```r
Sys.setenv(NHL_DATA_PATH = "C:/path/to/cleaned_historical_team_data.csv")
shiny::runApp("nhl_eda_app")
```

## Tabs

- **Overview**: row, season and franchise counts, era summary, and the cleaning log.
- **Trends**: season-by-season league averages for goals, penalties, power play, shots, age and spread. Era boundaries are marked.
- **Competitive balance**: the spread of points % and SRS rating across teams in each season.
- **Franchises**: points % by season for one franchise, plus a leaderboard for franchises with 40+ seasons.
- **Relationships**: a scatter of a chosen metric against points %, with a fitted line and the correlation.
- **Observations**: six data-driven findings. The numbers are calculated from the data at startup, and each has a follow-up angle.
- **Data**: the cleaned team-season table, filterable, with a CSV download.

## Cleaning rules (applied in `clean_nhl()`)

1. Remove 84 WHA rows. The World Hockey Association is not NHL data.
2. Remove 30 rows for 2004-05. That lockout season had no games, and its rows duplicate 2005-06 exactly.
3. Convert zeros to missing (NA) before each stat was recorded: shots, saves and shooting % before 1959; power play and penalty kill before 1933 or 1963; age before 1998.
4. Add a current franchise name (for example, Quebec Nordiques to Colorado Avalanche). This is a judgment call; edit `FRANCHISE_MAP` in `helpers.R` to change it.
5. Add season start year, era label and per-game goal figures.

The result is 1,695 NHL team-seasons across 106 seasons. Each step is logged in the app.

## Notes and known limits

- Shortened seasons (1994-95, 2012-13, 2019-20 and 2020-21) are handled with per-game metrics.
- Goals for and goals against differ by 2 in the 2006-07 season. The values are used as delivered.
- Correlations show association only. They do not establish cause.
- Percent fields use different scales: power play, penalty kill and shooting % are percentage points (0-100), while points % and save % are decimals.
- Chart text uses R's default graphics font. Teko and Roboto apply to the page, not the charts.

## Testing

`helpers.R` can be tested without Shiny:

```r
source("helpers.R")
res <- clean_nhl(read_raw_data())
res$log
build_observations(res$data)
```
