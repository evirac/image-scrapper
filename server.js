const express = require("express");
const { randomUUID } = require("node:crypto");
const fs = require("fs");
const https = require("https");
const path = require("path");
const { pipeline } = require("node:stream/promises");
const { setTimeout: delay } = require("node:timers/promises");
const { JSDOM } = require("jsdom");

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const PROGRESS_FILE = path.join(__dirname, "progress.json");
const REQUEST_TIMEOUT_MS = 60_000;
const MAX_ATTEMPTS = 3;
const RETRYABLE_CODES = new Set([
  "ETIMEDOUT", "ECONNRESET", "ECONNREFUSED", "EPIPE", "EAI_AGAIN",
  "ERR_STREAM_PREMATURE_CLOSE",
]);
const RETRYABLE_STATUSES = new Set([408, 429, 500, 502, 503, 504]);

// ── scraper core ──────────────────────────────────────────────────────────────

function request(url, signal, consume) {
  const timeout = AbortSignal.timeout(REQUEST_TIMEOUT_MS);

  return new Promise((resolve, reject) => {
    https
      .get(url, { signal: AbortSignal.any([signal, timeout]) }, (res) => {
        if (res.statusCode !== 200) {
          res.destroy();
          const error = new Error(`HTTP ${res.statusCode}`);
          error.statusCode = res.statusCode;
          reject(error);
          return;
        }

        // Wait for the response consumer to settle before cleaning up its output.
        resolve(consume(res));
      })
      .on("error", reject);
  }).catch((error) => {
    if (timeout.aborted && !signal.aborted) {
      throw Object.assign(new Error(`Request timed out after ${REQUEST_TIMEOUT_MS / 1000} seconds`), {
        code: "ETIMEDOUT",
        cause: error,
      });
    }
    throw error;
  });
}

async function retry(operation, signal, onRetry) {
  for (let attempt = 1; ; attempt++) {
    signal.throwIfAborted();
    try {
      return await operation(attempt);
    } catch (error) {
      signal.throwIfAborted();
      const retryable = RETRYABLE_CODES.has(error.code) || RETRYABLE_STATUSES.has(error.statusCode);
      if (!retryable || attempt === MAX_ATTEMPTS) throw error;

      onRetry(attempt + 1, error);
      await delay(1000 * attempt, undefined, { signal });
    }
  }
}

function fetchHtml(url, signal) {
  return request(url, signal, async (res) => {
    res.setEncoding("utf8");
    let html = "";
    for await (const chunk of res) html += chunk;
    return html;
  });
}

function extractPageLinks(html, pageUrl) {
  const { window } = new JSDOM(html, { url: pageUrl });
  try {
    const { document } = window;
    const reloadHandler = document.querySelector("#loadfail")?.getAttribute("onclick");
    const reloadToken = reloadHandler?.match(/^\s*return\s+nl\(['"]([\w-]+)['"]\)\s*;?\s*$/)?.[1];
    const reloadUrl = reloadToken ? new URL(pageUrl) : null;
    reloadUrl?.searchParams.set("nl", reloadToken);

    return {
      imageUrl: document.querySelector("#img")?.src || null,
      nextUrl: document.querySelector("#i3 a")?.href || null,
      reloadUrl: reloadUrl?.href,
    };
  } finally {
    window.close();
  }
}

async function downloadImage(url, filepath, signal) {
  const partialPath = `${filepath}.${randomUUID()}.part`;
  try {
    await request(url, signal, async (res) => {
      await pipeline(res, fs.createWriteStream(partialPath));
    });
    await fs.promises.rename(partialPath, filepath);
  } catch (error) {
    await fs.promises.rm(partialPath, { force: true });
    throw error;
  }
}

// ── progress helpers ──────────────────────────────────────────────────────────

function saveProgress(state) {
  fs.writeFileSync(PROGRESS_FILE, JSON.stringify(state, null, 2));
}

function loadProgress() {
  if (fs.existsSync(PROGRESS_FILE)) {
    try {
      return JSON.parse(fs.readFileSync(PROGRESS_FILE, "utf8"));
    } catch {
      return null;
    }
  }
  return null;
}

function clearProgress() {
  if (fs.existsSync(PROGRESS_FILE)) fs.unlinkSync(PROGRESS_FILE);
}

// ── SSE session state ─────────────────────────────────────────────────────────

let activeSession = null;

// ── API routes ────────────────────────────────────────────────────────────────

// Check for resumable session
app.get("/api/progress", (req, res) => {
  const p = loadProgress();
  res.json(p || { exists: false });
});

// Discard saved progress
app.post("/api/progress/clear", (req, res) => {
  clearProgress();
  res.json({ ok: true });
});

// Stop active download
app.post("/api/stop", (req, res) => {
  activeSession?.abort();
  res.json({ ok: true });
});

// Start / resume download — streams events via SSE
app.get("/api/download", async (req, res) => {
  // SSE headers
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders();

  const send = (type, payload) => {
    res.write(`data: ${JSON.stringify({ type, ...payload })}\n\n`);
  };

  // Parse query params (fresh start) or fall back to saved progress (resume)
  let startUrl, endPage, folder, currentPage, currentUrl;

  const saved = loadProgress();

  if (saved && req.query.resume === 'true') {
    // Auto-resume
    ({ startUrl, endPage, folder, currentPage, currentUrl } = saved);
    send("info", { message: `Resuming from page ${currentPage}…` });
  } else {
    startUrl = req.query.startUrl;
    endPage = parseInt(req.query.endPage);
    folder = req.query.folder || "downloads";
    currentPage = parseInt(req.query.startPage) || 1;
    currentUrl = startUrl;
  }

  if (!startUrl || !endPage || !folder) {
    send("error", { message: "Missing required parameters." });
    res.end();
    return;
  }

  // Ensure output folder exists
  const outputDir = path.join(__dirname, "downloads", folder);
  if (!fs.existsSync(outputDir)) fs.mkdirSync(outputDir, { recursive: true });

  // Register session for abort support
  const session = new AbortController();
  const { signal } = session;
  activeSession = session;

  send("start", { currentPage, endPage });

  while (currentUrl && currentPage <= endPage) {
    try {
      signal.throwIfAborted();
      const retryPageStep = (step, operation) => retry(operation, signal, (attempt, error) => {
        send("info", {
          message: `Page ${currentPage}: ${step} failed (${error.code || error.message}). Retrying (${attempt}/${MAX_ATTEMPTS})…`,
        });
      });

      send("progress", { currentPage, endPage, url: currentUrl, status: "fetching" });

      const html = await retryPageStep("fetching the page", () => fetchHtml(currentUrl, signal));
      const { imageUrl, nextUrl, reloadUrl } = extractPageLinks(html, currentUrl);

      if (!imageUrl) {
        send("error", { message: `No image found on page ${currentPage}.` });
        saveProgress({ startUrl, endPage, folder, currentPage, currentUrl });
        break;
      }

      const filepath = path.join(outputDir, `page_${currentPage}.jpg`);
      send("progress", { currentPage, endPage, url: imageUrl, status: "downloading" });
      let downloadUrl = imageUrl;
      let pendingReload = reloadUrl;
      await retryPageStep("downloading the image", async (attempt) => {
        if (attempt > 1 && pendingReload) {
          send("info", { message: `Page ${currentPage}: requesting an alternate image from the site.` });
          const alternateHtml = await fetchHtml(pendingReload, signal);
          const alternateImage = extractPageLinks(alternateHtml, pendingReload).imageUrl;
          if (alternateImage) downloadUrl = alternateImage;
          pendingReload = null;
        }
        await downloadImage(downloadUrl, filepath, signal);
      });

      send("progress", { currentPage, endPage, status: "done", file: filepath });

      currentPage++;
      currentUrl = nextUrl;

      if (!currentUrl) {
        if (currentPage <= endPage) {
          send("end", { message: "No next page found — reached the end." });
        }
        break;
      }

      // Save progress after every successful page
      saveProgress({ startUrl, endPage, folder, currentPage, currentUrl });

    } catch (err) {
      saveProgress({ startUrl, endPage, folder, currentPage, currentUrl });
      if (signal.aborted) {
        send("stopped", { message: "Download stopped by user.", currentPage });
      } else {
        send("error", { message: `Page ${currentPage} failed: ${err.message}` });
      }
      break;
    }

    await delay(1000);
  }

  if (currentPage > endPage) {
    clearProgress();
    send("complete", { message: "All pages downloaded successfully!" });
  }

  if (activeSession === session) activeSession = null;
  res.end();
});

// ── start ─────────────────────────────────────────────────────────────────────

const PORT = 3000;
app.listen(PORT, () => {
  console.log(`\n  Comic Scraper running at http://localhost:${PORT}\n`);
});
