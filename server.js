const express = require("express");
const fs = require("fs");
const https = require("https");
const path = require("path");
const { JSDOM } = require("jsdom");

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const PROGRESS_FILE = path.join(__dirname, "progress.json");

// ── scraper core ──────────────────────────────────────────────────────────────

function fetchHtml(url) {
  return new Promise((resolve, reject) => {
    https
      .get(url, (res) => {
        let data = "";
        res.on("data", (chunk) => (data += chunk));
        res.on("end", () => resolve(data));
      })
      .on("error", reject);
  });
}

function extractImageAndNextUrl(html) {
  const dom = new JSDOM(html);
  const imgElement = dom.window.document.querySelector("#img");
  const nextLink = dom.window.document.querySelector("#i3 a");
  return {
    imageUrl: imgElement ? imgElement.src : null,
    nextUrl: nextLink ? nextLink.href : null,
  };
}

function downloadImage(url, filepath) {
  return new Promise((resolve, reject) => {
    https.get(url, (res) => {
      if (res.statusCode === 200) {
        res
          .pipe(fs.createWriteStream(filepath))
          .on("error", reject)
          .once("close", () => resolve(filepath));
      } else {
        res.resume();
        reject(new Error(`HTTP ${res.statusCode}`));
      }
    });
  });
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

let activeSession = null; // { abort: boolean }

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
  if (activeSession) activeSession.abort = true;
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
  const session = { abort: false };
  activeSession = session;

  send("start", { currentPage, endPage });

  while (currentUrl && currentPage <= endPage) {
    if (session.abort) {
      send("stopped", { message: "Download stopped by user.", currentPage });
      saveProgress({ startUrl, endPage, folder, currentPage, currentUrl });
      break;
    }

    try {
      send("progress", { currentPage, endPage, url: currentUrl, status: "fetching" });

      const html = await fetchHtml(currentUrl);
      const { imageUrl, nextUrl } = extractImageAndNextUrl(html);

      if (!imageUrl) {
        send("error", { message: `No image found on page ${currentPage}.` });
        saveProgress({ startUrl, endPage, folder, currentPage, currentUrl });
        break;
      }

      const filepath = path.join(outputDir, `page_${currentPage}.jpg`);
      send("progress", { currentPage, endPage, url: imageUrl, status: "downloading" });
      await downloadImage(imageUrl, filepath);

      send("progress", { currentPage, endPage, status: "done", file: filepath });

      currentPage++;
      currentUrl = nextUrl;

      if (!currentUrl) {
        send("info", { message: "No next page found — reached the end." });
        break;
      }

      // Save progress after every successful page
      saveProgress({ startUrl, endPage, folder, currentPage, currentUrl });

    } catch (err) {
      send("error", { message: `Page ${currentPage} failed: ${err.message}` });
      saveProgress({ startUrl, endPage, folder, currentPage, currentUrl });
      break;
    }

    await new Promise((r) => setTimeout(r, 1000));
  }

  if (currentPage > endPage) {
    clearProgress();
    send("complete", { message: "All pages downloaded successfully!" });
  }

  activeSession = null;
  res.end();
});

// ── start ─────────────────────────────────────────────────────────────────────

const PORT = 3000;
app.listen(PORT, () => {
  console.log(`\n  Comic Scraper running at http://localhost:${PORT}\n`);
});
