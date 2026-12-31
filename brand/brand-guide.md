# Ricochet Brand Guide

## Positioning

Ricochet is an open-source reverse ETL platform built for data engineers who want warehouse models synced into operational tools without black-box SaaS markups or fragile scripts. It launches Snowflake-to-Salesforce first, prioritizing diff-based syncs, inspectable field mappings, and self-hostable execution.

The visual and verbal identity draws from optical instrumentation and technical drafting: a ricochet is not a random bounce, it is a calculated 90-degree deflection from source to destination.

**One-line descriptor**

> Open-source reverse ETL for deterministic warehouse-to-app syncs.

---

## Voice & Tone

### Three Principles

1. **Deterministic, not magical.** Explain what moved, how many rows changed, and why a record failed. Never hide behavior behind "smart" or "seamless" hand-waving.
2. **Direct to the engineer.** Use real data-stack terms (`upsert`, `diff`, `external ID`, `rate limit`, `bulk API`) without padding or hype.
3. **Calm under failure.** Sync errors happen in production. Surface the exact field, status code, and next action in one line.

### Do / Don't

| Do | Don't |
|---|---|
| "Upserted 4,120 Account records via Salesforce Bulk API 2.0 (0 rejected)." | "Your data was seamlessly synced with lightning speed!" |
| "Missing external ID on 14 rows. Fix `ACCOUNT_ID` in `MART_ACCOUNTS` and rerun." | "Oops! Something went wrong while activating your data." |
| "Preview the row diff before writing to Salesforce." | "Supercharge your revenue engine with AI-powered activation." |

---

## Color Palette

Warm drafting-paper neutrals paired with carbon ink and **Signal Vermilion** (`#C63816` light / `#F05A35` dark). No purple gradients, no neon glow.

### Usage Ratios

- **70% Canvas & Surface Neutrals** — drafting paper (`#F7F6F2` / `#FFFFFF`) or carbon (`#0F1114` / `#171A1F`)
- **20% Ink & Structural Hairlines** — carbon text and muted slate borders
- **10% Signal Accents & Semantic Status** — Signal Vermilion for primary actions and active routing; Instrument Teal for source/warehouse indicators; semantic colors strictly for sync health

### Light Mode (Default)

| Role | Token | Hex | Contrast vs Canvas (`#F7F6F2`) |
|---|---|---|---|
| Canvas | `--rc-bg-canvas` | `#F7F6F2` | — |
| Surface | `--rc-bg-surface` | `#FFFFFF` | — |
| Surface Subtle | `--rc-bg-subtle` | `#ECEAE3` | — |
| Border | `--rc-border` | `#D8D5CC` | — |
| Ink Primary | `--rc-ink-primary` | `#141619` | 16.76:1 (AAA) |
| Ink Secondary | `--rc-ink-secondary` | `#4A4F57` | 7.62:1 (AAA) |
| Ink Muted | `--rc-ink-muted` | `#5F6670` | 5.36:1 (AA) |
| Accent (Signal Vermilion) | `--rc-accent` | `#C63816` | 4.88:1 (AA) / 5.28:1 on `#FFFFFF` |
| Secondary (Instrument Teal) | `--rc-secondary` | `#0E6975` | 5.89:1 (AA) |
| Success | `--rc-success` | `#147347` | 5.43:1 (AA) |
| Warning | `--rc-warning` | `#995800` | 5.18:1 (AA) |
| Danger | `--rc-danger` | `#BE2626` | 5.56:1 (AA) |

### Dark Mode

| Role | Token | Hex | Contrast vs Surface (`#171A1F`) |
|---|---|---|---|
| Canvas | `--rc-bg-canvas` | `#0F1114` | — |
| Surface | `--rc-bg-surface` | `#171A1F` | — |
| Surface Subtle | `--rc-bg-subtle` | `#20242B` | — |
| Border | `--rc-border` | `#2C323B` | — |
| Ink Primary | `--rc-ink-primary` | `#F2F1EC` | 16.72:1 on canvas (AAA) |
| Ink Secondary | `--rc-ink-secondary` | `#A8AEB8` | 8.47:1 on canvas (AAA) |
| Ink Muted | `--rc-ink-muted` | `#828A96` | 5.42:1 on canvas (AA) |
| Accent (Signal Vermilion) | `--rc-accent` | `#F05A35` | 5.17:1 (AA) / 5.60:1 on canvas |
| Secondary (Instrument Teal) | `--rc-secondary` | `#3BB5C5` | 7.14:1 (AAA) |
| Success | `--rc-success` | `#36C97E` | 8.15:1 (AAA) |
| Warning | `--rc-warning` | `#EFA932` | 8.63:1 (AAA) |
| Danger | `--rc-danger` | `#F26464` | 5.63:1 (AA) |

---

## Typography

Open-source SIL OFL fonts from the IBM Plex family, with clean system fallbacks so the UI remains fast even offline or air-gapped.

- **Headings & UI (`--rc-font-sans`):** `'IBM Plex Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif`
- **SQL, Field Mappings, Run IDs, Metrics (`--rc-font-mono`):** `'IBM Plex Mono', ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace`

Optional Google Fonts import:

```html
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600&display=swap" />
```

**Guidelines:**
- Use `font-variant-numeric: tabular-nums` on all row counts, durations, timestamps, and API quota meters.
- Use `600` (SemiBold) for titles and wordmarks, `500` (Medium) for labels and buttons, `400` (Regular) for body copy. Avoid thin (`300`) and extra-bold (`800`) weights.
- Keep uppercase labels exclusively in `--rc-font-mono` at `12px` with `0.05em` letter-spacing (e.g., `SNOWFLAKE -> SALESFORCE`).

---

## Logo Usage

Files:
- `brand/logo.svg` — Primary horizontal lockup (mark + wordmark), default for light backgrounds.
- `brand/logo-mark.svg` — Standalone icon mark for favicons, navigation rails, GitHub avatars, and tight containers.

### Geometry
A monoline 90-degree deflection ray in Carbon (`#141619`) bouncing cleanly off a horizontal Signal Vermilion (`#C63816`) datum plate, terminating in an exit arrow pointing forward.

### Clearspace & Minimum Size
- **Clearspace:** Maintain at least `0.5x` the mark height on all four sides (e.g., `16px` around a `32px` mark).
- **Minimum size (mark only):** `16px` height digital / `6mm` print.
- **Minimum size (full lockup):** `24px` height digital / `12mm` print.

### Dark Surfaces & Monochrome
- On dark backgrounds (`#0F1114` / `#171A1F`), invert the ray and wordmark to `#F2F1EC` and brighten the datum plate to `#F05A35`.
- For single-color contexts (stamps, terminal banners, fax/print), render the entire mark in `#141619` or `#F2F1EC`.
- Do not rotate the mark, add drop shadows, apply gradients, or replace the vermilion datum with other accent colors.

---

## UI Motifs

- **Hairline geometry:** Prefer `1px solid var(--rc-border)` dividers and crisp `2px–4px` radii over blurred shadows or pill cards.
- **Explicit directional routes:** Represent every sync as a clean monospace path (`SNOWFLAKE -> SALESFORCE`), using Instrument Teal for source nodes and Signal Vermilion for active destination writes.
- **Diff-first feedback:** Show `+inserted`, `~updated`, `-skipped`, and `!rejected` counts side by side in tabular monospace before and after runs.
- **90° / 45° accents:** Use subtle angled dividers or a `3px` vermilion left/bottom accent bar (mirroring the logo's datum plate) to mark active navigation items or live sync runs.

---

## Accessibility Notes

- All text and accent pairings are verified at **WCAG AA (>= 4.5:1)** or **AAA (>= 7:1)** in both light and dark themes.
- **Button ink rule:** Use `#FFFFFF` text on `#C63816` in light mode (`5.28:1`), and `#141619` text on `#F05A35` in dark mode (`5.37:1`). Always use `var(--rc-accent-ink)` rather than hardcoding white.
- **Focus visibility:** Interactive controls should render a `2px solid var(--rc-focus-ring)` outline with `2px` offset on `:focus-visible`.
- **Never color alone:** Pair status colors with explicit text labels or icons (`SYNCED`, `DRIFT`, `FAILED`) so colorblind operators can scan run logs accurately.
- **Reduced motion:** `tokens.css` zeroes motion durations automatically under `@media (prefers-reduced-motion: reduce)`.

---

## Example Microcopy

1. **Sync completion summary (UI run header / CLI output)**
   > `sync_8f2a` finished in 14.2s — 1,248 upserted, 312 unchanged, 0 rejected (`SNOWFLAKE.MARTS.ACCOUNTS -> Salesforce.Account`).

2. **Schema drift / validation error (inline alert)**
   > Sync paused: Salesforce rejected 6 rows with `INVALID_FIELD: Annual_ARR__c`. Update the field mapping or remove the column from the source query, then dry-run again.

3. **Empty state (first sync screen)**
   > No syncs configured yet. Connect Snowflake, select a model, and preview the exact Salesforce diff before writing a single record.
