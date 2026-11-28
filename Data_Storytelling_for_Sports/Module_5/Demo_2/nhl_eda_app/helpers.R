# =============================================================================
# helpers.R -- data cleaning and analysis functions for the NHL team EDA.
# Sourced by app.R. Contains no Shiny code so it can be tested on its own:
#   source("helpers.R"); res <- clean_nhl(read_raw_data()); res$data
# =============================================================================

suppressPackageStartupMessages({
  library(dplyr)
  library(readr)
})

# ---- 1. Locate the raw CSV --------------------------------------------------
# Looks in the app folder, its parent (Demo_2), then an env-var override.
read_raw_data <- function(file_name = "cleaned_historical_team_data.csv") {
  override <- Sys.getenv("NHL_DATA_PATH", unset = "")
  candidates <- c(
    override,
    file.path(getwd(), file_name),
    file.path(getwd(), "..", file_name),
    file.path(dirname(normalizePath(".", mustWork = FALSE)), file_name)
  )
  candidates <- candidates[nzchar(candidates)]
  hit <- candidates[file.exists(candidates)][1]
  if (is.na(hit)) {
    stop("Could not find ", file_name, ". Set NHL_DATA_PATH or place the app in the Demo_2 subfolder.")
  }
  readr::read_csv(hit, show_col_types = FALSE, progress = FALSE)
}

# ---- 2. Cleaning -------------------------------------------------------------
# Franchise lineage: teams that changed names or cities map to one current name.
FRANCHISE_MAP <- c(
  "Chicago Black Hawks"      = "Chicago Blackhawks",
  "Toronto Arenas"           = "Toronto Maple Leafs",
  "Toronto St. Patricks"     = "Toronto Maple Leafs",
  "Detroit Cougars"          = "Detroit Red Wings",
  "Detroit Falcons"          = "Detroit Red Wings",
  "Atlanta Flames"           = "Calgary Flames",
  "Kansas City Scouts"       = "New Jersey Devils",
  "Colorado Rockies"         = "New Jersey Devils",
  "Quebec Nordiques"         = "Colorado Avalanche",
  "Mighty Ducks of Anaheim"  = "Anaheim Ducks",
  "Hartford Whalers"         = "Carolina Hurricanes",
  "Minnesota North Stars"    = "Dallas Stars",
  "Oakland Seals"            = "California Golden Seals",
  "Phoenix Coyotes"          = "Arizona Coyotes"
)

# Years in which each stat was first recorded. Zeros before these years are
# zero-filled placeholders, so they are converted to NA.
RECORDED_FROM <- c(
  PP = 1933, SHG = 1933, PPA = 1918, SHA = 1918,
  PPO = 1963, PP_PCT = 1963, PPOA = 1963, PK_PCT = 1963,
  SHOTS = 1959, SHOT_PCT = 1959, SAVES = 1959, SAVE_PCT = 1959,
  AVG_AGE = 1998
)

ERA_LABELS <- c("1917-1941", "1942-1969", "1970-1979", "1980-1999", "2000-2023")

clean_nhl <- function(raw) {
  log_rows <- list()
  add_log <- function(step, rows, note) {
    log_rows[[length(log_rows) + 1]] <<- data.frame(Step = step, Rows_or_Cells = rows, Note = note,
                                          stringsAsFactors = FALSE)
  }
  add_log("Raw rows loaded", nrow(raw), "Source file as delivered")

  df <- raw %>%
    mutate(
      season_start = as.integer(substr(SEASON, 1, 4)),
      season_label = paste0(season_start, "-", substr(as.character(season_start + 1), 3, 4))
    )

  is_wha <- grepl("WHA", df$SEASON, fixed = TRUE)
  add_log("Dropped WHA rows", sum(is_wha),
          "World Hockey Association seasons are not NHL data")
  df <- df[!is_wha, ]

  is_intl <- df$TEAM %in% c("Soviet All-Stars", "Czechoslovakia", "Finland")
  add_log("International/all-star teams removed", sum(is_intl),
          "Only found inside WHA seasons, so already counted above")
  df <- df[!is_intl, ]

  is_lockout <- df$SEASON == "2004_2005"
  add_log("Dropped 2004-05 lockout rows", sum(is_lockout),
          "No games were played in 2004-05; these rows are identical to 2005-06 on every stat column")
  df <- df[!is_lockout, ]

  df <- df %>%
    mutate(
      franchise = ifelse(TEAM %in% names(FRANCHISE_MAP), FRANCHISE_MAP[TEAM], TEAM),
      franchise = case_when(
        TEAM == "Winnipeg Jets" & season_start < 1996 ~ "Arizona Coyotes",
        TEAM == "Atlanta Thrashers" ~ "Winnipeg Jets",
        TEAM == "Ottawa Senators" & season_start < 1935 ~ "Ottawa Senators (original)",
        TEAM == "Ottawa Senators" ~ "Ottawa Senators",
        TRUE ~ franchise
      ),
      era = factor(
        case_when(TIME_PERIOD == 1 ~ ERA_LABELS[1], TIME_PERIOD == 2 ~ ERA_LABELS[2],
                  TIME_PERIOD == 3 ~ ERA_LABELS[3], TIME_PERIOD == 4 ~ ERA_LABELS[4],
                  TRUE ~ ERA_LABELS[5]),
        levels = ERA_LABELS
      )
    )

  na_cells <- 0
  for (col in names(RECORDED_FROM)) {
    idx <- df$season_start < RECORDED_FROM[[col]]
    na_cells <- na_cells + sum(df[[col]][idx] == 0, na.rm = TRUE)
    df[[col]][idx] <- NA
  }
  add_log("Zeros set to NA in pre-recording seasons", na_cells,
          "Shots, power play, penalty kill and age were zero-filled before they were recorded")

  df <- df %>%
    mutate(
      GF_per_game = GF / GP,
      GA_per_game = GA / GP,
      GD_per_game = (GF - GA) / GP
    ) %>%
    arrange(season_start, RANK)

  add_log("Clean rows", nrow(df), paste0(n_distinct(df$season_start), " seasons, ",
                                         n_distinct(df$franchise), " franchises"))
  list(data = df, log = bind_rows(log_rows))
}

# ---- 3. Analysis --------------------------------------------------------------
season_trends <- function(df) {
  df %>%
    group_by(season_start) %>%
    summarise(
      teams = n(),
      GF_per_game = mean(GF_per_game),
      GA_per_game = mean(GA_per_game),
      PIM_per_game = mean(PIM_PER_GAME),
      PP_PCT = mean(PP_PCT, na.rm = TRUE),
      PK_PCT = mean(PK_PCT, na.rm = TRUE),
      AVG_AGE = mean(AVG_AGE, na.rm = TRUE),
      SAVE_PCT = mean(SAVE_PCT, na.rm = TRUE),
      Shots_per_game = sum(SHOTS, na.rm = TRUE) / sum(GP[!is.na(SHOTS)]),
      SD_PTS_PCT = sd(PTS_PCT),
      SD_SRS = sd(SRS),
      .groups = "drop"
    ) %>%
    mutate(across(where(is.numeric), ~ ifelse(is.nan(.x) | is.infinite(.x), NA_real_, .x)))
}

era_summary <- function(df) {
  df %>%
    group_by(era) %>%
    summarise(
      Seasons = n_distinct(season_start),
      Team_seasons = n(),
      GF_per_game = mean(GF_per_game),
      GA_per_game = mean(GA_per_game),
      PIM_per_game = mean(PIM_PER_GAME),
      PP_PCT = mean(PP_PCT, na.rm = TRUE),
      PK_PCT = mean(PK_PCT, na.rm = TRUE),
      SD_PTS_PCT = sd(PTS_PCT),
      .groups = "drop"
    )
}

franchise_summary <- function(df, min_seasons = 40) {
  df %>%
    group_by(franchise) %>%
    summarise(
      Seasons = n_distinct(season_start),
      Avg_PTS_PCT = mean(PTS_PCT),
      Avg_GF_per_game = mean(GF_per_game),
      Avg_GA_per_game = mean(GA_per_game),
      .groups = "drop"
    ) %>%
    filter(Seasons >= min_seasons) %>%
    arrange(desc(Avg_PTS_PCT))
}

# Pearson correlation of each metric with points percentage, over a year range.
correlations_with_pts <- function(df, from = 1998, to = 2023) {
  d <- df %>% filter(season_start >= from, season_start <= to)
  metrics <- c("GF_per_game", "GA_per_game", "PP_PCT", "PK_PCT", "SHOT_PCT",
               "SAVE_PCT", "PIM_PER_GAME", "AVG_AGE", "SRS")
  data.frame(
    Metric = metrics,
    r = vapply(metrics, function(m) {
      ok <- complete.cases(d[[m]], d$PTS_PCT)
      if (sum(ok) < 3) NA_real_ else cor(d[[m]][ok], d$PTS_PCT[ok])
    }, numeric(1)),
    n = vapply(metrics, function(m) sum(complete.cases(d[[m]], d$PTS_PCT)), integer(1)),
    row.names = NULL, stringsAsFactors = FALSE
  )
}

# ---- 4. Observations (numbers are computed from the data, not typed in) ----
season_lbl <- function(y) paste0(y, "-", substr(as.character(y + 1), 3, 4))

# Returns a list of list(title, text, followup). Used by the Observations tab.
build_observations <- function(df) {
  st <- season_trends(df)
  modern <- st %>% filter(season_start >= 1970)
  peak_gpg <- modern %>% slice_max(GF_per_game, n = 1)
  trough_gpg <- modern %>% slice_min(GF_per_game, n = 1)
  st_2005 <- st %>% filter(season_start == 2005)
  st_latest <- st %>% filter(season_start == max(season_start))
  pim_peak <- st %>% slice_max(PIM_per_game, n = 1)
  st_1998 <- st %>% filter(season_start == 1998)
  balance_mid <- mean(st$SD_PTS_PCT[st$season_start >= 1998 & st$season_start <= 2018], na.rm = TRUE)
  balance_recent <- mean(st$SD_PTS_PCT[st$season_start >= 2019], na.rm = TRUE)
  balance_70s <- mean(st$SD_PTS_PCT[st$season_start >= 1970 & st$season_start <= 1979], na.rm = TRUE)
  age <- st %>% filter(!is.na(AVG_AGE))
  cors <- correlations_with_pts(df)
  r_of <- function(m) cors$r[cors$Metric == m]
  first_season <- df %>% group_by(franchise) %>% summarise(first = min(season_start), .groups = "drop")
  expansion_names <- first_season$franchise[first_season$first >= 1967]
  expansion <- df %>%
    filter(franchise %in% expansion_names) %>%
    group_by(franchise) %>%
    mutate(yrs = season_start - min(season_start)) %>%
    ungroup() %>%
    filter(yrs <= 2)
  league_post1967 <- df %>% filter(season_start >= 1967)

  list(
    list(
      title = "Scoring peaked in the early 1980s, bottomed out in 2003, then recovered",
      text = sprintf(paste0("League goals per team-game peaked at %.2f in %s (1970 onward) and fell to %.2f in %s. ",
                            "It rose to %.2f in %s and reached %.2f in %s."),
                     peak_gpg$GF_per_game, season_lbl(peak_gpg$season_start),
                     trough_gpg$GF_per_game, season_lbl(trough_gpg$season_start),
                     st_2005$GF_per_game, season_lbl(2005),
                     st_latest$GF_per_game, season_lbl(max(st$season_start))),
      followup = "Test the 2004-05 rule changes against the scoring data. Expect a clear step up in 2005-06."
    ),
    list(
      title = "Penalties collapsed while the power play gained ground",
      text = sprintf(paste0("Penalty minutes per team-game peaked at %.1f in %s and were %.1f in %s (a %.0f%% drop). ",
                            "Power-play conversion rose from %.1f%% in %s to %.1f%% in %s, while the penalty kill fell from %.1f%% to %.1f%%."),
                     pim_peak$PIM_per_game, season_lbl(pim_peak$season_start),
                     st_latest$PIM_per_game, season_lbl(max(st$season_start)),
                     100 * (1 - st_latest$PIM_per_game / pim_peak$PIM_per_game),
                     st_1998$PP_PCT, season_lbl(1998), st_latest$PP_PCT, season_lbl(max(st$season_start)),
                     st_1998$PK_PCT, st_latest$PK_PCT),
      followup = "Look at enforcement and rule changes as the driver. A penalty-rate-by-era story would be a strong angle."
    ),
    list(
      title = "Competitive balance widened again after 2019",
      text = sprintf(paste0("The spread of points percentage across teams averaged %.3f from 1998-99 to 2018-19 and %.3f from 2019-20 to 2023-24. ",
                            "The 1970s averaged %.3f, which is wider than the 1998-99 to 2018-19 period."),
                     balance_mid, balance_recent, balance_70s),
      followup = "Separate the effect of the pandemic-shortened seasons from the trend. Check whether the 2021 expansion matters."
    ),
    list(
      title = "Expansion teams started well below the league average",
      text = sprintf(paste0("Franchises that entered in 1967 or later averaged %.3f points percentage in their first three seasons, ",
                            "compared with %.3f for all teams from 1967 to 2023."),
                     mean(expansion$PTS_PCT), mean(league_post1967$PTS_PCT)),
      followup = "Build an expansion-curve analysis by years since entry to show how long new teams take to catch up."
    ),
    list(
      title = "Goals drive winning more than penalties do",
      text = sprintf(paste0("From 1998-99 to 2023-24, points percentage correlates %.2f with goals scored per game and %.2f with goals allowed per game. ",
                            "It correlates %.2f with power-play percentage and only %.2f with penalty minutes."),
                     r_of("GF_per_game"), r_of("GA_per_game"), r_of("PP_PCT"), r_of("PIM_PER_GAME")),
      followup = "Use a simple regression to rank the drivers of winning, and decide whether the story is about scoring or defense."
    ),
    list(
      title = "Teams got older, and older teams did slightly better",
      text = sprintf(paste0("Average roster age rose from %.1f in %s to %.1f in %s. ",
                            "Across 1998-99 to 2023-24 team-seasons, age correlates %.2f with points percentage, a weak positive link."),
                     age$AVG_AGE[age$season_start == min(age$season_start)], season_lbl(min(age$season_start)),
                     age$AVG_AGE[age$season_start == max(age$season_start)], season_lbl(max(age$season_start)),
                     r_of("AVG_AGE")),
      followup = "Check whether the age link holds after controlling for team quality (SRS) and era."
    )
  )
}
