# =============================================================================
# app.R -- NHL team stats exploratory data analysis (1917-2024)
# Data Punk Media branded dashboard. Dark theme by default, with a light mode
# toggle in the top bar.
#
# Run locally from R or RStudio:
#   shiny::runApp("nhl_eda_app")       # from the Demo_2 folder
# Or open app.R in RStudio and click "Run App".
# See README.md for package installation.
# =============================================================================

library(shiny)
library(ggplot2)
library(DT)
library(dplyr)
library(scales)

helper_file <- if (file.exists("helpers.R")) "helpers.R" else file.path("nhl_eda_app", "helpers.R")
source(helper_file)

`%||%` <- function(a, b) if (is.null(a)) b else a

# ---- Brand palette (Data Punk Media) -----------------------------------------
brand <- list(
  red     = "#EF4137",
  magenta = "#DE297B",
  purple  = "#431E69",
  lilac   = "#9280A6",
  pink    = "#E59ABC",
  grey    = "#D3D3D3"
)

# Era colours. ERA_LABELS comes from helpers.R.
era_palette <- setNames(
  c(brand$red, brand$magenta, brand$lilac, brand$pink, brand$grey),
  ERA_LABELS
)

# Colours for ggplot panels, matched to the current theme ("dark" or "light").
plot_colours <- function(mode) {
  if (identical(mode, "light")) {
    list(bg = "#FFFFFF", fg = "#1A0F26", muted = "#5B4E6B", grid = "#E5DDEE")
  } else {
    list(bg = "#24163A", fg = "#FFFFFF", muted = "#B9AFC9", grid = "#3B2656")
  }
}

theme_punk <- function(mode) {
  pc <- plot_colours(mode)
  theme_minimal(base_size = 14) +
    theme(
      plot.background   = element_rect(fill = pc$bg, colour = NA),
      panel.background  = element_rect(fill = pc$bg, colour = NA),
      panel.grid.major  = element_line(colour = pc$grid),
      panel.grid.minor  = element_blank(),
      text              = element_text(colour = pc$fg),
      axis.text         = element_text(colour = pc$muted),
      plot.title        = element_text(colour = pc$fg, face = "bold"),
      strip.text        = element_text(colour = pc$fg, face = "bold"),
      legend.background = element_rect(fill = pc$bg, colour = NA),
      legend.key        = element_rect(fill = pc$bg, colour = NA)
    )
}

# ---- Load and clean once at startup ----------------------------------------
cleaned <- clean_nhl(read_raw_data())
dat <- cleaned$data
cleaning_log <- cleaned$log
trends <- season_trends(dat)
observations <- build_observations(dat)
season_range <- range(dat$season_start)
franchise_choices <- sort(unique(dat$franchise))

season_lbl <- function(y) paste0(y, "-", substr(as.character(y + 1), 3, 4))

trend_metrics <- c(
  "Goals for per game"          = "GF_per_game",
  "Goals against per game"      = "GA_per_game",
  "Penalty minutes per game"    = "PIM_per_game",
  "Power-play %"                = "PP_PCT",
  "Penalty-kill %"              = "PK_PCT",
  "Shots per game"              = "Shots_per_game",
  "Save %"                      = "SAVE_PCT",
  "Average roster age"          = "AVG_AGE",
  "Spread of points % (SD)"     = "SD_PTS_PCT"
)

relationship_metrics <- c(
  "Goals for per game"       = "GF_per_game",
  "Goals against per game"   = "GA_per_game",
  "Power-play %"             = "PP_PCT",
  "Penalty-kill %"           = "PK_PCT",
  "Shot %"                   = "SHOT_PCT",
  "Save %"                   = "SAVE_PCT",
  "Penalty minutes per game" = "PIM_PER_GAME",
  "Average roster age"       = "AVG_AGE",
  "SRS (rating)"             = "SRS"
)

era_breaks <- c(1942, 1970, 1980, 2000)

# ---- Styling -----------------------------------------------------------------
# Colours are CSS variables. The default is the dark theme. Setting
# data-theme="light" on the <html> element switches to the light theme.
punk_css <- "
:root {
  --bg: #120A1C; --panel: #1A0F26; --card: #24163A; --fg: #FFFFFF; --muted: #B9AFC9;
  --border: #3B2656; --accent: #EF4137; --accent2: #DE297B;
}
[data-theme='light'] {
  --bg: #F6F2FA; --panel: #FFFFFF; --card: #FFFFFF; --fg: #1A0F26; --muted: #5B4E6B;
  --border: #D9CFE4; --accent: #EF4137; --accent2: #DE297B;
}

body {
  background: var(--bg); color: var(--fg);
  font-family: 'Roboto', 'Segoe UI', Arial, sans-serif; font-weight: 300;
}
h1, h2, h3, h4, h5, h6 {
  font-family: 'Teko', 'Bebas Neue', sans-serif; text-transform: uppercase;
  letter-spacing: 0.02em; font-weight: 600; color: var(--fg);
}
h3 { font-size: 2.1em; margin-top: 24px; }
label, .control-label { color: var(--fg); font-weight: 400; }
a { color: var(--accent); }
.note { color: var(--muted); font-size: 0.92em; }

/* Numbers and statistics use Arial */
.stat-value, .num { font-family: Arial, Helvetica, sans-serif; }

/* Top bar */
.navbar-default {
  background: var(--panel); border: 0; border-bottom: 3px solid var(--accent);
  border-radius: 0; margin-bottom: 0;
}
.navbar-default .navbar-brand { height: auto; padding: 6px 15px; }
.navbar-default .navbar-nav > li > a {
  color: var(--fg); font-family: 'Teko', sans-serif; font-size: 1.3em;
  letter-spacing: 0.04em; text-transform: uppercase;
}
.navbar-default .navbar-nav > li > a:hover,
.navbar-default .navbar-nav > li > a:focus { color: var(--accent2); background: transparent; }
.navbar-default .navbar-nav > .active > a,
.navbar-default .navbar-nav > .active > a:hover,
.navbar-default .navbar-nav > .active > a:focus {
  color: var(--accent); background: transparent; box-shadow: inset 0 -3px 0 var(--accent);
}

.brand { display: flex; align-items: center; gap: 10px; }
.brand-logo { height: 44px; width: auto; }
.brand-name {
  font-family: 'Teko', sans-serif; font-size: 2em; line-height: 1;
  letter-spacing: 0.04em; color: var(--fg);
}
.brand-tag { background: var(--accent); color: #FFFFFF; padding: 0 8px; margin-left: 6px; }
.brand-app {
  font-family: 'Roboto', sans-serif; font-weight: 300; font-size: 0.85em; color: var(--muted);
  margin-left: 12px; padding-left: 12px; border-left: 1px solid var(--border);
}

.mode-bar { text-align: right; padding: 12px 20px 0; }
.mode-toggle {
  background: transparent; color: var(--accent); border: 2px solid var(--accent);
  border-radius: 0; font-family: 'Teko', sans-serif; font-size: 1.2em;
  letter-spacing: 0.05em; text-transform: uppercase; padding: 2px 14px;
}
.mode-toggle:hover, .mode-toggle:focus { background: var(--accent); color: #FFFFFF; }

/* Content blocks */
.well {
  background: var(--card); border: 1px solid var(--border); border-radius: 0; box-shadow: none;
}
.stat-card {
  background: var(--card); border-top: 4px solid var(--accent);
  padding: 14px 16px; margin-bottom: 14px; box-shadow: 0 2px 6px rgba(0, 0, 0, 0.25);
}
.stat-value { font-size: 2.4em; font-weight: 700; color: var(--accent); line-height: 1.1; }
.stat-label { color: var(--muted); font-size: 0.92em; }
.obs-card {
  background: var(--card); border-left: 4px solid var(--accent2);
  padding: 14px 18px; margin-bottom: 14px;
}
.obs-card h4 { margin-top: 0; color: var(--accent2); font-size: 1.5em; }

/* Inputs */
.form-control, .selectize-input, .selectize-dropdown {
  background: var(--panel); color: var(--fg); border: 1px solid var(--border);
  border-radius: 0; box-shadow: none;
}
.selectize-dropdown .option.active, .selectize-dropdown .option:hover {
  background: var(--accent); color: #FFFFFF;
}
.irs--shiny .irs-bar, .irs--shiny .irs-single, .irs--shiny .irs-from, .irs--shiny .irs-to {
  background: var(--accent); border-top-color: var(--accent);
}
.irs--shiny .irs-line { background: var(--border); }
.irs--shiny .irs-handle { border-color: var(--accent); }
.btn-default {
  background: var(--accent); color: #FFFFFF; border: 0; border-radius: 0;
}
.btn-default:hover, .btn-default:focus { background: var(--accent2); color: #FFFFFF; }

/* Tables */
table.dataTable { color: var(--fg); border-collapse: collapse; }
table.dataTable tbody tr { background: var(--panel) !important; }
table.dataTable.stripe tbody tr.odd,
table.dataTable.display tbody tr.odd { background: var(--card) !important; }
table.dataTable thead th, table.dataTable thead td {
  color: var(--accent); border-bottom: 2px solid var(--accent) !important;
  font-family: 'Teko', sans-serif; font-size: 1.25em; letter-spacing: 0.03em;
}
table.dataTable tbody td { border-top: 1px solid var(--border) !important; }
.dataTables_wrapper, .dataTables_wrapper label, .dataTables_info { color: var(--fg) !important; }
.dataTables_wrapper input, .dataTables_wrapper select {
  background: var(--panel); color: var(--fg); border: 1px solid var(--border);
}
.dataTables_wrapper .dataTables_paginate .paginate_button { color: var(--fg) !important; }
.dataTables_wrapper .dataTables_paginate .paginate_button.current {
  background: var(--accent) !important; color: #FFFFFF !important; border: 0 !important;
}
"

# Google Fonts: Teko for headings, Roboto for body text. Arial is used for numbers.
google_fonts <- tags$link(
  rel = "stylesheet",
  href = "https://fonts.googleapis.com/css2?family=Teko:wght@400;600;700&family=Roboto:wght@300;400;700&display=swap"
)

# Light/dark toggle. Sends the current mode to the server as input$mode.
mode_js <- "
$(document).on('click', '#mode_toggle', function () {
  var isLight = document.documentElement.getAttribute('data-theme') === 'light';
  var next = isLight ? 'dark' : 'light';
  if (next === 'light') {
    document.documentElement.setAttribute('data-theme', 'light');
  } else {
    document.documentElement.removeAttribute('data-theme');
  }
  $(this).text(next === 'light' ? 'Dark mode' : 'Light mode');
  Shiny.setInputValue('mode', next, {priority: 'event'});
});
$(document).on('shiny:connected', function () {
  var mode = document.documentElement.getAttribute('data-theme') === 'light' ? 'light' : 'dark';
  Shiny.setInputValue('mode', mode);
});
"

stat_card <- function(value_id, label) {
  div(class = "stat-card",
      div(class = "stat-value", textOutput(value_id, inline = TRUE)),
      div(class = "stat-label", label))
}

# ---- UI ----------------------------------------------------------------------
ui <- navbarPage(
  title = div(class = "brand",
              img(src = "data_punk_mascot.png", class = "brand-logo", alt = "Data Punk Media mascot"),
              span(class = "brand-name", "DATA PUNK", span(class = "brand-tag", "MEDIA")),
              span(class = "brand-app", "NHL Team Stats EDA, 1917-2024")),
  windowTitle = "NHL Team Stats EDA | Data Punk Media",
  header = tagList(
    tags$head(google_fonts, tags$style(HTML(punk_css)), tags$script(HTML(mode_js))),
    div(class = "mode-bar",
        tags$button(id = "mode_toggle", type = "button", class = "btn btn-sm mode-toggle", "Light mode"))
  ),

  tabPanel("Overview",
    fluidRow(
      column(3, stat_card("n_rows", "Team-seasons after cleaning")),
      column(3, stat_card("n_seasons", "Seasons (1917-18 to 2023-24)")),
      column(3, stat_card("n_franchises", "Franchises (after lineage mapping)")),
      column(3, stat_card("n_teams_now", "Teams in the 2023-24 season"))
    ),
    h3("Eras in the data"),
    p("The source file tags each row with an era code. Averages below are per team-game.", class = "note"),
    DTOutput("era_table"),
    h3("What was cleaned"),
    p("The raw file was processed in the app at startup. Each step is logged here so the cleaning is visible.", class = "note"),
    DTOutput("log_table")
  ),

  tabPanel("Trends",
    sidebarLayout(
      sidebarPanel(
        selectInput("trend_metric", "Metric", choices = trend_metrics, selected = "GF_per_game"),
        sliderInput("trend_years", "Season (start year)", min = season_range[1], max = season_range[2],
                    value = season_range, step = 1, sep = ""),
        p("Dashed lines mark era boundaries: 1942, 1970, 1980 and 2000.", class = "note"),
        p("Blank regions mean the stat was not recorded in that period.", class = "note")
      ),
      mainPanel(
        plotOutput("trend_plot", height = "420px"),
        p(textOutput("trend_caption"), class = "note")
      )
    )
  ),

  tabPanel("Competitive balance",
    sidebarLayout(
      sidebarPanel(
        sliderInput("bal_years", "Season (start year)", min = season_range[1], max = season_range[2],
                    value = season_range, step = 1, sep = ""),
        p("Spread = standard deviation across teams within a season. Higher values mean a wider gap between the best and worst teams.", class = "note")
      ),
      mainPanel(plotOutput("balance_plot", height = "480px"))
    )
  ),

  tabPanel("Franchises",
    sidebarLayout(
      sidebarPanel(
        selectInput("franchise", "Franchise", choices = franchise_choices, selected = "Montreal Canadiens"),
        p("Franchises are grouped by lineage: for example, the Quebec Nordiques are counted within the Colorado Avalanche.", class = "note")
      ),
      mainPanel(
        plotOutput("franchise_plot", height = "360px"),
        h4("Franchise leaderboard (40+ seasons)"),
        DTOutput("franchise_table")
      )
    )
  ),

  tabPanel("Relationships",
    sidebarLayout(
      sidebarPanel(
        selectInput("rel_metric", "Compare against points %", choices = relationship_metrics, selected = "GF_per_game"),
        sliderInput("rel_years", "Season (start year)", min = season_range[1], max = season_range[2],
                    value = c(1998, season_range[2]), step = 1, sep = ""),
        p(textOutput("rel_stats"), class = "note")
      ),
      mainPanel(plotOutput("rel_plot", height = "460px"))
    )
  ),

  tabPanel("Observations",
    fluidRow(column(10,
      h3("Data-driven observations"),
      p("Each number on this page is calculated from the cleaned data when the app starts. Use each follow-up as a starting point for a deeper analysis or a data story.", class = "note"),
      uiOutput("observation_cards"),
      h3("Caveats for any story built on this data"),
      tags$ul(
        tags$li("The 2004-05 lockout season had no games. Its rows were duplicates of 2005-06 and were removed."),
        tags$li("Shots, power-play, penalty-kill and age fields were recorded only in later seasons. Earlier zeros are missing values, not true zeros."),
        tags$li("Seasons vary in length. 1994-95, 2012-13, 2019-20 and 2020-21 were shortened, and early seasons had 22 to 70 games. Per-game metrics handle this, but season totals do not."),
        tags$li("Goals for and goals against differ by 2 in the 2006-07 season. The values are used as delivered."),
        tags$li("Franchise names are grouped by lineage. This is a judgment call and can be changed in helpers.R.")
      )
    ))
  ),

  tabPanel("Data",
    h3("Cleaned team-season data"),
    p("One row per team per season, with franchise, era and per-game fields added.", class = "note"),
    downloadButton("download_clean", "Download cleaned CSV"),
    br(), br(),
    DTOutput("data_table")
  )
)

# ---- Server ------------------------------------------------------------------
server <- function(input, output, session) {

  # "dark" until the browser reports otherwise
  mode <- reactive(input$mode %||% "dark")

  output$n_rows <- renderText(format(nrow(dat), big.mark = ","))
  output$n_seasons <- renderText(n_distinct(dat$season_start))
  output$n_franchises <- renderText(n_distinct(dat$franchise))
  output$n_teams_now <- renderText(sum(dat$season_start == max(dat$season_start)))

  output$era_table <- renderDT({
    era_summary(dat) %>%
      mutate(across(c(GF_per_game, GA_per_game, PIM_per_game, PP_PCT, PK_PCT, SD_PTS_PCT), ~ round(.x, 3))) %>%
      datatable(rownames = FALSE, options = list(dom = "t", pageLength = 10))
  })

  output$log_table <- renderDT({
    datatable(cleaning_log, rownames = FALSE, options = list(dom = "t", pageLength = 10))
  })

  trend_sub <- reactive({
    trends %>%
      filter(season_start >= input$trend_years[1], season_start <= input$trend_years[2]) %>%
      filter(!is.na(.data[[input$trend_metric]]))
  })

  output$trend_plot <- renderPlot({
    d <- trend_sub()
    validate(need(nrow(d) > 0, "No data for this metric in the selected seasons."))
    pc <- plot_colours(mode())
    label <- names(trend_metrics)[trend_metrics == input$trend_metric]
    breaks <- era_breaks[era_breaks >= input$trend_years[1] & era_breaks <= input$trend_years[2]]
    ggplot(d, aes(x = season_start, y = .data[[input$trend_metric]])) +
      geom_vline(xintercept = breaks, linetype = "dashed", colour = pc$muted) +
      geom_line(colour = brand$red, linewidth = 0.9) +
      geom_point(colour = brand$magenta, size = 1.6) +
      labs(x = "Season (start year)", y = label) +
      theme_punk(mode())
  })

  output$trend_caption <- renderText({
    d <- trend_sub()
    paste0("Showing ", nrow(d), " seasons with data for this metric.")
  })

  output$balance_plot <- renderPlot({
    pc <- plot_colours(mode())
    d <- trends %>% filter(season_start >= input$bal_years[1], season_start <= input$bal_years[2])
    long <- bind_rows(
      d %>% transmute(season_start, value = SD_PTS_PCT, measure = "Spread of points % across teams"),
      d %>% transmute(season_start, value = SD_SRS, measure = "Spread of SRS rating across teams")
    ) %>% filter(!is.na(value))
    ggplot(long, aes(season_start, value)) +
      geom_vline(xintercept = era_breaks, linetype = "dashed", colour = pc$muted) +
      geom_line(colour = brand$red, linewidth = 0.9) +
      geom_point(colour = brand$magenta, size = 1.4) +
      facet_wrap(~measure, ncol = 1, scales = "free_y") +
      labs(x = "Season (start year)", y = NULL) +
      theme_punk(mode())
  })

  output$franchise_plot <- renderPlot({
    pc <- plot_colours(mode())
    d <- dat %>% filter(franchise == input$franchise)
    ggplot(d, aes(season_start, PTS_PCT)) +
      geom_hline(yintercept = 0.5, colour = pc$muted) +
      geom_point(colour = brand$red, size = 1.8) +
      scale_y_continuous(labels = percent_format(accuracy = 1)) +
      labs(title = input$franchise, x = "Season (start year)", y = "Points %") +
      theme_punk(mode())
  })

  output$franchise_table <- renderDT({
    franchise_summary(dat, min_seasons = 40) %>%
      mutate(across(starts_with("Avg"), ~ round(.x, 3))) %>%
      datatable(rownames = FALSE, options = list(pageLength = 10))
  })

  rel_sub <- reactive({
    dat %>% filter(season_start >= input$rel_years[1], season_start <= input$rel_years[2]) %>%
      filter(!is.na(.data[[input$rel_metric]]))
  })

  output$rel_plot <- renderPlot({
    pc <- plot_colours(mode())
    d <- rel_sub()
    label <- names(relationship_metrics)[relationship_metrics == input$rel_metric]
    ggplot(d, aes(.data[[input$rel_metric]], PTS_PCT)) +
      geom_point(aes(colour = era), alpha = 0.7, size = 1.8) +
      geom_smooth(method = "lm", formula = y ~ x, se = TRUE, colour = pc$fg, linewidth = 0.8) +
      scale_colour_manual(values = era_palette, drop = FALSE) +
      scale_y_continuous(labels = percent_format(accuracy = 1)) +
      labs(x = label, y = "Points %", colour = "Era") +
      theme_punk(mode())
  })

  output$rel_stats <- renderText({
    d <- rel_sub()
    if (nrow(d) < 3) return("Not enough data for this range.")
    r <- cor(d[[input$rel_metric]], d$PTS_PCT, use = "complete.obs")
    paste0("Pearson r = ", round(r, 2), " across ", nrow(d), " team-seasons. Correlation is not causation.")
  })

  output$observation_cards <- renderUI({
    lapply(observations, function(o) {
      div(class = "obs-card",
          h4(o$title),
          p(o$text),
          p(tags$em("Follow-up: "), o$followup))
    })
  })

  output$data_table <- renderDT({
    dat %>%
      select(season_label, TEAM, franchise, era, RANK, GP, W, L, T, OL, PTS, PTS_PCT,
             GF, GA, GF_per_game, GA_per_game, SRS, SOS, PP_PCT, PK_PCT, SHOTS, SAVE_PCT, AVG_AGE) %>%
      mutate(across(where(is.numeric), ~ round(.x, 3))) %>%
      datatable(filter = "top", rownames = FALSE, options = list(pageLength = 25, scrollX = TRUE))
  })

  output$download_clean <- downloadHandler(
    filename = function() "nhl_team_seasons_clean.csv",
    content = function(file) readr::write_csv(dat, file, na = "")
  )
}

shinyApp(ui, server)
