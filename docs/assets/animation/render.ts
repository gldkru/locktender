import puppeteer from "puppeteer-core";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { $ } from "bun";

const FPS = 20;
const chrome = process.env.CHROME_PATH ?? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const scene = new URL("./scene.html#capture", import.meta.url).href;
const output = new URL("../how-it-works.gif", import.meta.url).pathname;
const frames = mkdtempSync(join(tmpdir(), "locktender-frames-"));

const browser = await puppeteer.launch({ executablePath: chrome, args: ["--allow-file-access-from-files"] });
try {
  const page = await browser.newPage();
  await page.setViewport({ width: 760, height: 580, deviceScaleFactor: 1 });
  await page.goto(scene, { waitUntil: "load" });
  const duration: number = await page.evaluate("window.DURATION");
  const stage = (await page.$("#stage"))!;
  const total = Math.round(duration * FPS);
  for (let i = 0; i < total; i++) {
    await page.evaluate(`window.render(${i / FPS})`);
    await stage.screenshot({ path: join(frames, `${String(i).padStart(4, "0")}.png`) });
  }
} finally {
  await browser.close();
}

const filters = "split[a][b];[a]palettegen=max_colors=128:stats_mode=diff[p];[b][p]paletteuse=dither=bayer:bayer_scale=4:diff_mode=rectangle";
await $`ffmpeg -y -loglevel error -framerate ${FPS} -i ${join(frames, "%04d.png")} -filter_complex ${filters} -loop 0 ${output}`;
rmSync(frames, { recursive: true });
console.log(output);
