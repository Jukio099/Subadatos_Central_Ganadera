const CUTOFF = /^Corte de los datos mostrados \(Central Ganadera\): (\d{4}-\d{2}-\d{2})$/;
const LOTS = /^Tradicional \(([1-9]\d*) subastas, ([1-9]\d*) lotes\)$/;
const WAKE = "Yes, get this app back up!";
const HEADING = "🐄 Mercado Ganadero — Central Ganadera";
function dayNumber(raw) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(raw ?? "")) throw Error("Invalid ISO date");
  const d = new Date(raw + "T00:00:00Z");
  if (!Number.isFinite(+d) || d.toISOString().slice(0,10) !== raw) throw Error("Invalid ISO date");
  return +d / 86400000;
}
function validateEvidence(heading, lots, caption, today, maxLagDays) {
  const m = LOTS.exec(lots ?? ""), c = CUTOFF.exec(caption ?? "");
  if (heading?.trim() !== HEADING || !m || !c) throw Error("Central Ganadera heading, positive lot count or cutoff missing");
  const ageDays=dayNumber(today)-dayNumber(c[1]);
  if (ageDays < 0) throw Error("Future data cutoff");
  if (maxLagDays !== undefined && (!Number.isSafeInteger(maxLagDays) || maxLagDays < 0)) throw Error("Invalid maximum age");
  if (maxLagDays !== undefined && ageDays > maxLagDays) throw Error("Data cutoff exceeds configured maximum age");
  const lotCount = Number(m[2]);
  if (!Number.isSafeInteger(lotCount)) throw Error("Invalid lot count");
  return {lotCount, cutoff:c[1], ageDays};
}
async function probe(page, url, {wake=false, today, maxLagDays, timeout=100000}) {
  const response=await page.goto(url, {waitUntil:"domcontentloaded",timeout:30000});
  if (!response?.ok()) throw Error("Navigation failed: " + (response?.status() ?? "no response"));
  if (new URL(page.url()).origin !== new URL(url).origin) throw Error("Unexpected redirect");
  const button=page.getByRole("button",{name:WAKE,exact:true});
  const heading=page.getByRole("heading",{name:HEADING,exact:true});
  const caption=page.getByText(CUTOFF);
  const lots=page.getByText(LOTS);
  const waitVisible = locator=>locator.waitFor({state:"visible",timeout});
  await Promise.any([waitVisible(button),waitVisible(caption)]).catch(()=>{throw Error("Neither a Central Ganadera cutoff nor wake prompt appeared");});
  let woke=false;
  if (await button.isVisible()) {
    if (!wake) throw Error("Dashboard hibernating; wake not requested");
    if (new URL(page.url()).origin !== new URL(url).origin) throw Error("Unexpected redirect");
    await button.click({timeout:10000});
    woke=true;
    await button.waitFor({state:"hidden",timeout});
  }
  await Promise.all([heading,lots,caption].map(waitVisible));
  const data=validateEvidence(...(await Promise.all([heading,lots,caption].map(locator=>locator.innerText({timeout})))),today,maxLagDays);
  if (new URL(page.url()).origin !== new URL(url).origin) throw Error("Unexpected redirect");
  const marker=page.locator("#subadatos-dashboard-ready");
  if (await marker.count()) {
    const [status, rows, cutoff]=await Promise.all(["data-status","data-rows","data-cutoff"].map(k=>marker.getAttribute(k)));
    if (status!=="ready" || !/^[1-9]\d*$/.test(rows ?? "") || !Number.isSafeInteger(Number(rows)) || cutoff!==data.cutoff)
      throw Error("Readiness marker conflicts with displayed evidence");
  }
  return {...data,woke,markerPresent:!!(await marker.count())};
}
function maxAgeFromEnv(raw) {
  if (raw === undefined || raw === "") return undefined;
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(Number(raw))) throw Error("Invalid STREAMLIT_MAX_DATA_LAG_DAYS");
  return Number(raw);
}
async function main() {
  const url=new URL(process.env.STREAMLIT_APP_URL ?? "");
  if (url.protocol!=="https:" || url.username || url.password) throw Error("Expected HTTPS dashboard URL");
  const today=new Intl.DateTimeFormat("en-CA",{timeZone:"America/Bogota",year:"numeric",month:"2-digit",day:"2-digit"}).format(new Date());
  const options={today,maxLagDays:maxAgeFromEnv(process.env.STREAMLIT_MAX_DATA_LAG_DAYS)};
  const {chromium}=require("playwright");
  const browser=await chromium.launch();
  try {
    const page=await browser.newPage();
    const first=await probe(page,url.href,{...options,wake:process.env.GITHUB_EVENT_NAME==="workflow_dispatch" && process.env.STREAMLIT_MANUAL_WAKE==="true"});
    await page.close();
    const verified=first.woke ? await probe(await browser.newPage(),url.href,options) : first;
    console.log(JSON.stringify({ready:true,...verified,woke:first.woke,maxLagDays:options.maxLagDays??null}));
  } finally {await browser.close();}
}
if (require.main===module) main().catch(e=>{console.error(e.message);process.exitCode=1;});
module.exports={validateEvidence,probe,maxAgeFromEnv};
