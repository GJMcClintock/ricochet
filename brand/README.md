# Ricochet Brand Kit

Compact visual identity and design tokens for **Ricochet** — open-source reverse ETL for deterministic warehouse-to-app syncs (Snowflake -> Salesforce first).

## Direction

Technical drafting meets optical instrumentation: warm drafting-paper canvas (`#F7F6F2`), carbon ink (`#141619`), Signal Vermilion (`#C63816` / `#F05A35`), Instrument Teal (`#0E6975` / `#3BB5C5`), and IBM Plex Sans + Mono. No purple gradients, rockets, or generic SaaS decoration.

## Files

| File | Purpose |
|---|---|
| `brand/brand-guide.md` | Positioning, voice & tone, verified WCAG palette, typography, logo rules, UI motifs, accessibility, microcopy |
| `brand/tokens.css` | Drop-in CSS custom properties (light + dark mode, type scale, 4px spacing grid, crisp radii, shadows, motion) |
| `brand/logo.svg` | Primary horizontal lockup (mark + wordmark, `188x40` viewBox, light background) |
| `brand/logo-mark.svg` | Icon-only precision deflection mark (`32x32` viewBox) |
| `brand/social-card.svg` | OpenGraph / social preview card (`1200x630` viewBox) with mark, descriptor, route badge, and palette |

## Quick Usage

```html
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600&display=swap" />
<link rel="stylesheet" href="./brand/tokens.css" />
```

Light mode is active by default; dark mode activates automatically via `prefers-color-scheme: dark` or explicitly with `data-theme="dark"` on `<html>`.
