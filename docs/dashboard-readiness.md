# Central Ganadera dashboard readiness

Run `node --test scripts/verify-dashboard.test.cjs` for deterministic fixtures. Install the probe runtime with `npm install --no-save --package-lock=false playwright@1.65.0` then `npx playwright install chromium`.

Read-only smoke check: `STREAMLIT_APP_URL=https://subadatos-centralganadera.streamlit.app/ STREAMLIT_MANUAL_WAKE=false node scripts/verify-dashboard.cjs`.

GitHub Actions requires the `STREAMLIT_APP_URL` repository variable. The optional `STREAMLIT_MAX_DATA_LAG_DAYS` adds a freshness limit; if unset, the check reports age without asserting freshness. The workflow cannot wake the dashboard. Hibernation fails the check. A passing run means the selected Central Ganadera view rendered data on that run, not that it will remain available. GitHub schedules and Streamlit Community Cloud can still lapse or hibernate. Use a staged always-on host if reliable no-click access is required.
