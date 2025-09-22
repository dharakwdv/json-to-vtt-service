// vlc-hls-subtitles.js (revised with MPEGTS & X-TIMESTAMP-MAP)
const io = require("socket.io-client");
const fs = require("fs");
const path = require("path");
const https = require("https");
const http = require("http");
const moment = require("moment");
const { execSync, spawn } = require("child_process");

require("dotenv").config();
const config = {
  // --- STT socket ---
  socketUrl: process.env.SOCKET_URL || "ws://3.19.41.145:8080",
  userId: process.env.USER_ID || "user123",
  videoSource: process.env.VIDEO_SOURCE || "WISEDV_01",
  sourceLink: process.env.SOURCE_LINK || "http://15.204.53.67:5560/NIC/SD480/SD480.m3u8",
  language: process.env.LANGUAGE || "hi",

  // --- Video (media) playlist you poll ---
  manifestLink: process.env.MANIFEST_LINK || "http://15.204.53.67:5560/NIC/SD480/SD480.m3u8",

  // --- Poll cadence ---
  manifestPollMs: 3000,

  // --- Output layout ---
  outDir: "./output",
  subtitlesDir: "subtitles",
  keepLastNSegments: 120,

  downloadMediaSegments: false,

  // --- Timing ---
  tsClock: 90000, // MPEG-TS 90kHz
};

class LiveHLSSubtitlesService {
  constructor(cfg = config) {
    this.config = cfg;
    this.socket = null;

    this.segments = new Map(); // seq -> segment
    this.segmentOrder = [];     // ordered window of seqs
    this.currentMediaSequence = null;
    this.currentDiscontinuitySequence = 0;
    this.transcriptBuffer = [];
    this.isRunning = false;

    // --- MPEGTS anchoring for current continuity block ---
    this.baseMpegts = null;       // first packet PTS (90kHz) for the base segment
    this.baseStartEpoch = null;   // UTC seconds for the base segment start
    this.baseSeq = null;          // seq of the base segment

    this.ensureDirectories();
  }

  ensureDirectories() {
    if (!fs.existsSync(this.config.outDir))
      fs.mkdirSync(this.config.outDir, { recursive: true });
    const subsPath = path.join(this.config.outDir, this.config.subtitlesDir);
    if (!fs.existsSync(subsPath)) fs.mkdirSync(subsPath, { recursive: true });
  }

  // ---------- ffprobe helpers ----------
  ffprobePTS(fileUrl) {
    try {
    //   const cmd = `ffprobe -v error -select_streams v:0 -show_packets -of csv=p=0 -show_entries packet=pts "${fileUrl}" | head -n 1`;
      const cmd = `ffprobe -v error -select_streams v:0 -show_entries packet=pts -of csv=p=0 -read_intervals "%+#1" "${fileUrl}"`;
      const out = execSync(cmd).toString().trim();
      const pts = Number(out.split(",")[0]);
      return Number.isFinite(pts) ? pts : null;
    } catch (e) {
      console.error("ffprobe error:", e.message);
      return null;
    }
  }

    ffprobePTS1(fileUrl) {
        return new Promise((resolve) => {
            console.log("Probing PTS for", fileUrl);
            const args = [
                "-v", "error",
                "-read_intervals", "0%+#0.1",  // limit scan to ~0.1s of video
                "-select_streams", "v:0",
                "-show_packets",
                "-show_entries", "packet=pts",
                "-of", "csv=p=0",
                fileUrl,
            ];

            const child = spawn("ffprobe", args);

            let buffer = "";
            let resolved = false;

            child.stdout.on("data", (chunk) => {
                buffer += chunk.toString();

                // Split into lines (handles both \n and \r\n)
                const lines = buffer.split(/\r?\n/);

                // If we got at least one full line, parse it
                if (lines.length > 1 && !resolved) {
                    const firstLine = lines.find((l) => l.trim().length > 0);
                    if (firstLine) {
                        const pts = Number(firstLine.split(",")[0]);
                        resolved = true;
                        child.kill("SIGKILL"); // stop ffprobe early
                        return resolve(Number.isFinite(pts) ? pts : null);
                    }
                }
            });

            child.stderr.on("data", (chunk) => {
                // You can log ffprobe errors if needed
                // console.error("ffprobe stderr:", chunk.toString());
            });

            child.on("error", (err) => {
                if (!resolved) {
                    resolved = true;
                    resolve(null);
                }
            });

            child.on("close", () => {
                if (!resolved) resolve(null);
            });
        });
    }

  makeAbsoluteUrl(manifestUrl, maybeRelative) {
    try {
        console.log("Resolving URL:", manifestUrl, "+", maybeRelative);
      const u = new URL(maybeRelative, manifestUrl);
      return u.toString();
    } catch {
      const base = manifestUrl.replace(/[^/]+$/, "");
      return base + maybeRelative.replace(/^\//, "");
    }
  }

  async start() {
    console.log("🚀 Starting Live HLS Subtitles Service (sync & segment-relative) …");
    this.isRunning = true;
    this.connectWebSocket();
    this.generateMasterPlaylist(); // write once
    this.startManifestPolling();
    console.log("✅ Service started");
  }

  stop() {
    console.log("🛑 Stopping…");
    this.isRunning = false;
    if (this.socket) this.socket.disconnect();
    console.log("✅ Stopped");
  }

  // ---------- WebSocket ----------
  connectWebSocket() {
    console.log("🔌 Connecting to WebSocket with configrations:", this.config);
    this.socket = io(this.config.socketUrl, {
      transports: ["websocket"],
      timeout: 10000,
      reconnection: true,
      reconnectionDelay: 2000,
      reconnectionAttempts: 10,
    });

    this.socket.on("connect", () => {
      console.log("✅ WebSocket connected");
      // this.socket.emit("resetEverything", null);
      // this.socket.emit("requestStart", {
      //   source: this.config.videoSource,
      //   sourceLink: this.config.sourceLink,
      //   language: this.config.language,
      //   id: this.config.userId,
      // });
      console.log(`📡 Requested transcription for ${this.config.videoSource}`);
    });

    this.socket.on("custom_transcription", (data) => {
        console.log("Received custom_transcription:", data);
        this.handleTranscript(data);
    });

    this.socket.on("disconnect", (r) =>
      console.log("❌ WebSocket disconnected:", r)
    );
    this.socket.on("connect_error", (e) =>
      console.error("🔴 WebSocket error:", e.message)
    );

    const ch = `${this.config.userId}_transcript`;
    this.socket.on(ch, (data) => this.handleTranscript(data));
    console.log(`👂 Listening for transcripts on: ${ch}`);
  }

formatTimestamp(unixTime) {
  const date = new Date(unixTime * 1000); // convert seconds → ms
  const hh = String(date.getUTCHours()).padStart(2, "0");
  const mm = String(date.getUTCMinutes()).padStart(2, "0");
  const ss = String(date.getUTCSeconds()).padStart(2, "0");
  return `${hh}:${mm}:${ss}`;
}
  handleTranscript(data) {
    //append json into array into transcript.json
    
    console.log("handleTranscript:", data);
    try {
      const t = data;
      if (!t) return;

      const startTime = Number(t.startTime);
      const endTime = Number(t.endTime);
      if (!Number.isFinite(startTime) || !Number.isFinite(endTime)) return;

      this.transcriptBuffer.push({
        startTime,
        endTime,
        text: t.text,
        language: t.language || this.config.language,
      });

          const entry = {
      startTime: this.formatTimestamp(startTime),
      endTime: this.formatTimestamp(endTime),
      text: t.text,
      language: t.language || this.config.language,
      detectedLanguage: t.detectedLanguage || null,
    };

        fs.appendFileSync(
      "transcript.json",
      JSON.stringify(entry, null, 2) + ",\n"
    );
          // append into transcript.json


      // this.mapTranscriptsToSegments();
    } catch (e) {
      console.error("handleTranscript error:", e);
    }
  }

  // ---------- Poll video manifest ----------
  startManifestPolling() {
    const poll = async () => {
      if (!this.isRunning) return;
      try {
        await this.fetchAndParseManifest();
        await this.ensureMpegtsForWindow();  // <<<<<<<<<< added
        // this.mapTranscriptsToSegments();
        this.generateSubtitlesPlaylist(); // mirror video window
        this.cleanupOldSegmentsLive();
      } catch (e) {
        console.error("🔴 Manifest poll error:", e?.message || e);
      }
      setTimeout(poll, this.config.manifestPollMs);
    };
    poll();
  }

  fetchAndParseManifest() {
    return new Promise((resolve, reject) => {
      const url = new URL(this.config.manifestLink);
      const client = url.protocol === "https:" ? https : http;

      client
        .get(this.config.manifestLink, (res) => {
          let data = "";
          res.on("data", (c) => (data += c));
          res.on("end", () => {
            try {
              this.parseManifest(data);
              this.atomicWrite(path.join(this.config.outDir, "video.m3u8"), data);
              resolve();
            } catch (e) {
              reject(e);
            }
          });
        })
        .on("error", reject);
    });
  }

  parseManifest(content) {
    const lines = content
      .split("\n")
      .map((s) => s.trim())
      .filter(Boolean);

    const newSegments = [];
    let mediaSequence = null;
    let currentPDT = null;
    let segIndex = 0;
    let discontinuityNext = false;

    for (let i = 0; i < lines.length; i++) {
    
      const line = lines[i];

      if (line.startsWith("#EXT-X-MEDIA-SEQUENCE:")) {
        mediaSequence = parseInt(line.split(":")[1], 10);
      } else if (line.startsWith("#EXT-X-DISCONTINUITY-SEQUENCE:")) {
        this.currentDiscontinuitySequence = parseInt(line.split(":")[1], 10) || 0;
      } else if (line.startsWith("#EXT-X-PROGRAM-DATE-TIME:")) {
        currentPDT = moment.utc(line.slice(25)).unix(); // applies to NEXT seg
      } else if (line === "#EXT-X-DISCONTINUITY") {
        discontinuityNext = true; // applies to NEXT seg
      } else if (line.startsWith("#EXTINF:")) {
        const duration = parseFloat(line.split(":")[1].split(",")[0]);
        const uri =
          lines[i + 1] && !lines[i + 1].startsWith("#") ? lines[i + 1] : null;
        if (!uri) continue;

        if (!Number.isFinite(mediaSequence)) continue; // malformed
        const seq = mediaSequence + segIndex;
        const baseName = path.basename(uri, ".ts");

        // If no PDT was set, derive from previous segment end or now.
        // if (!currentPDT) {
        //   if (newSegments.length) {
        //     currentPDT = newSegments[newSegments.length - 1].endEpoch;
        //   } else if (this.segmentOrder.length) {
        //     const lastSeq = this.segmentOrder[this.segmentOrder.length - 1];
        //     const last = this.segments.get(lastSeq);
        //     currentPDT = last ? last.endEpoch : moment.utc().unix();
        //   } else {
        //     currentPDT = moment.utc().unix();
        //   }
        // }
        console.log(`current sequence ${seq} currentPDT ${currentPDT}, startEpoch ${currentPDT + (segIndex * duration)} || endEpoch ${currentPDT + (segIndex * duration) + duration}`);
        newSegments.push({
          seq,
          uri,
          baseName,
          duration,
          startEpoch: currentPDT + (segIndex * duration),
          endEpoch: currentPDT + (segIndex * duration) + duration,
          transcripts: [],
          vttGenerated: false,
          disc: discontinuityNext, // mark if this seg starts a new block
          mpegts: null,
        });

        // consume per-seg flags
        segIndex++;
        discontinuityNext = false;
        // currentPDT = null; // PDT applies to just the following segment
      }
    }

    this.updateSegmentsIncremental(newSegments, mediaSequence);

    console.log(
      `📺 Window: ${this.segmentOrder.length} segs, seq ${this.currentMediaSequence}–${this.currentMediaSequence + this.segmentOrder.length - 1}`
    );
  }

  updateSegmentsIncremental(newSegments, mediaSequence) {
    this.currentMediaSequence = mediaSequence;
    const order = [];

    for (const ns of newSegments) {
      const existing = this.segments.get(ns.seq);
      if (existing) {
        ns.transcripts = existing.transcripts;
        ns.vttGenerated = existing.vttGenerated;
        ns.mpegts = existing.mpegts;
      } else {
        console.log(
          `➕ seg #${ns.seq} ${ns.baseName} (${ns.duration.toFixed(2)}s)${ns.disc ? " [DISCONTINUITY]" : ""}`
        );
      }
      this.segments.set(ns.seq, ns);
      order.push(ns.seq);

      // If this segment is marked as the start of a new discontinuity block,
      // reset MPEGTS base so the next ensureMpegtsForWindow() will probe anew.
      if (ns.disc) {
        this.baseMpegts = null;
        this.baseStartEpoch = null;
        this.baseSeq = null;
      }
    }

    this.segmentOrder = order;
    this.ensureVTTFiles();       // create empty VTTs for all visible segments
    // (We compute mpegts in ensureMpegtsForWindow() on poll)
    // this.mapTranscriptsToSegments();
  }

  extractBaseName(uri) {
    const filename = uri.split("/").pop();
    return filename.replace(/\.[^/.]+$/, "");
  }

  ensureVTTFiles() {
    const subsPath = path.join(this.config.outDir, this.config.subtitlesDir);
    for (const seq of this.segmentOrder) {
      const seg = this.segments.get(seq);
      if (!seg) continue;
      const vttPath = path.join(subsPath, `${seg.baseName}.vtt`);
      if (!fs.existsSync(vttPath)) {
        this.atomicWrite(vttPath, "WEBVTT\n\n");
        console.log(`📄 Created empty VTT: ${seg.baseName}.vtt`);
      }
      this.mapTranscriptToVtt(vttPath, seg);
    }
    // Clean up transcriptBuffer: remove only those whose endTime is before the earliest segment's startEpoch
    if (this.segmentOrder.length > 0) {
      const earliestStart = this.segments.get(this.segmentOrder[0]).startEpoch;
      this.transcriptBuffer = this.transcriptBuffer.filter(tr => tr.endTime > earliestStart);
    }
  }


  mapTranscriptToVtt(vttPath, segment) {
    // For each transcript in buffer, if it overlaps this segment, map the overlapping portion
    for (const tr of this.transcriptBuffer) {
      // Check for overlap
      if (tr.endTime > segment.startEpoch && tr.startTime < segment.endEpoch) {
        // Calculate the overlap window
        const overlapStart = Math.max(tr.startTime, segment.startEpoch);
        const overlapEnd = Math.min(tr.endTime, segment.endEpoch);
        const relStart = overlapStart - segment.startEpoch;
        const relEnd = overlapEnd - segment.startEpoch;
        if (relEnd <= relStart) continue;

        // Avoid duplicate cues
        const dup = segment.transcripts.some(
          (t) =>
            Math.abs(t.relStart - relStart) < 0.1 &&
            Math.abs(t.relEnd - relEnd) < 0.1 &&
            t.text === tr.text
        );
        if (dup) continue;

        // Add the portion of the transcript that overlaps this segment
        segment.transcripts.push({
          ...tr,
          relStart,
          relEnd,
        });

        segment.vttGenerated = false;
        console.log(`🧭 mapped transcript (partial/overlap) → segment ${segment.baseName}`);
      }
    }
  }
  // ---------- MPEGTS anchoring & per-seg calculation ----------
  async ensureMpegtsForWindow() {
    if (!this.segmentOrder.length) return;

    // If we don't have a base yet, or we just started a new block, probe the first visible segment
    if (this.baseMpegts === null) {
      const firstSeq = this.segmentOrder[0];
      const firstSeg = this.segments.get(firstSeq);
      if (!firstSeg) return;

      // Build absolute TS URL to probe
      const tsUrl = this.makeAbsoluteUrl(this.config.manifestLink, firstSeg.uri);
      const pts = await this.ffprobePTS(tsUrl);
      if (pts == null) {
        console.warn("⚠️ Could not probe PTS for base segment; X-TIMESTAMP-MAP will be omitted until probe succeeds.");
        return; // will try again on next poll
      }

      this.baseMpegts = pts;
      this.baseStartEpoch = firstSeg.startEpoch;
      this.baseSeq = firstSeg.seq;

      console.log(`🎯 MPEGTS base set: seq=${this.baseSeq}, mpegts=${this.baseMpegts}, start=${this.baseStartEpoch}`);
    }

    // With a base, compute MPEGTS for all visible segments:
    // mpegts(seg) = baseMpegts + (seg.startEpoch - baseStartEpoch) * 90k
    for (const seq of this.segmentOrder) {
      const seg = this.segments.get(seq);
      if (!seg) continue;
      if (this.baseMpegts == null || this.baseStartEpoch == null) {
        seg.mpegts = null;
      } else {
        const delta = (seg.startEpoch - this.baseStartEpoch) * this.config.tsClock;
        seg.mpegts = Math.max(0, Math.round(this.baseMpegts + delta));
      }

      this.generateVTTForSegment(seg);
      seg.vttGenerated = true;
      // console.log(`   seg #${seg.seq} ${seg.baseName}: mpegts=${seg.mpegts}, start=${seg.startEpoch}`);
    }
  }

  // ---------- transcripts → segments ----------
  mapTranscriptsToSegments() {
    if (!this.transcriptBuffer.length || !this.segmentOrder.length) return;

    let mapped = 0, generated = 0;
    const cutoff = Date.now() / 1000 - 30;

    for (const tr of this.transcriptBuffer) {
      let match = null;
      for (const seq of this.segmentOrder) {
        const seg = this.segments.get(seq);
        if (tr.startTime >= seg.startEpoch && tr.startTime < seg.endEpoch) {
          match = seg;
          break;
        }
      }
      if (!match) continue;

      const relStart = Math.max(0, tr.startTime - match.startEpoch);
      const relEnd = Math.min(
        match.duration,
        Math.max(relStart + 0.001, tr.endTime - match.startEpoch)
      );
      if (relEnd <= relStart) continue;

      const dup = match.transcripts.some(
        (t) =>
          Math.abs(t.relStart - relStart) < 0.1 &&
          Math.abs(t.relEnd - relEnd) < 0.1 &&
          t.text === tr.text
      );
      if (dup) continue;

      match.transcripts.push({ ...tr, relStart, relEnd });
      match.vttGenerated = false;
      mapped++;
    }

    for (const seq of this.segmentOrder) {
      const seg = this.segments.get(seq);
      if (seg && !seg.vttGenerated && seg.transcripts.length) {
        this.generateVTTForSegment(seg);
        seg.vttGenerated = true;
        generated++;
      }
    }

    if (mapped) {
      console.log(`🧭 mapped ${mapped} transcripts → generated ${generated} VTTs`);
    }

    this.transcriptBuffer = this.transcriptBuffer.filter((t) => t.endTime >= cutoff);
  }

  generateVTTForSegment(seg) {
    const subsPath = path.join(this.config.outDir, this.config.subtitlesDir);
    const vttPath = path.join(subsPath, `${seg.baseName}.vtt`);
    const vtt = this.generateVTTContentRelative(seg);
    this.atomicWrite(vttPath, vtt);
    console.log(`📄 VTT ${seg.baseName}.vtt (${seg.transcripts.length} cues)`);
  }

  // Segment-relative WebVTT + (optional) X-TIMESTAMP-MAP
  generateVTTContentRelative(seg) {
    let header = "WEBVTT\n";
    if (Number.isFinite(seg.mpegts)) {
      header += `X-TIMESTAMP-MAP=LOCAL:00:00:00.000,MPEGTS:${seg.mpegts}\n`;
    }
    header += "\n";

    const transcripts = seg.transcripts || [];
    const sorted = [...transcripts].sort((a, b) => a.relStart - b.relStart);

    let body = "";
    for (const t of sorted) {
      body += `${this.formatVTTTime(t.relStart)} --> ${this.formatVTTTime(t.relEnd)}\n${t.text}\n\n`;
    }
    return header + body;
  }

  // hh:mm:ss.mmm (no locale issues)
  formatVTTTime(seconds) {
    const s = Math.max(0, Number(seconds) || 0);
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    const sec = s % 60;
    return `${String(h).padStart(2, "0")}:${String(m).padStart(2, "0")}:${sec.toFixed(3).padStart(6, "0")}`;
  }

  // ---------- playlist writers ----------
  generateSubtitlesPlaylist() {
    if (!this.segmentOrder.length) return;

    const segs = this.segmentOrder.map((seq) => this.segments.get(seq)).filter(Boolean);
    const maxDur = Math.max(...segs.map((s) => s.duration));
    const target = Math.ceil(maxDur || 6);

    let out = "#EXTM3U\n";
    out += "#EXT-X-VERSION:3\n";
    out += `#EXT-X-TARGETDURATION:${target}\n`;
    out += `#EXT-X-MEDIA-SEQUENCE:${this.currentMediaSequence}\n`;
    out += `#EXT-X-DISCONTINUITY-SEQUENCE:${this.currentDiscontinuitySequence}\n`;

    for (const s of segs) {
      out += `#EXT-X-PROGRAM-DATE-TIME:${moment.unix(s.startEpoch).utc().format("YYYY-MM-DDTHH:mm:ss.SSS")}Z\n`;
      out += `#EXTINF:${s.duration.toFixed(2)},\n`;
      out += `${this.config.subtitlesDir}/${s.baseName}.vtt\n`;
    }

    this.atomicWrite(path.join(this.config.outDir, "subtitles.m3u8"), out);
    console.log(`🎬 subtitles.m3u8 updated: seq ${this.currentMediaSequence}, ${segs.length} items`);
  }

  generateMasterPlaylist() {
    const content = `#EXTM3U
#EXT-X-VERSION:3
#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="Hindi",LANGUAGE="${this.config.language}",DEFAULT=YES,AUTOSELECT=YES,URI="subtitles.m3u8"
#EXT-X-STREAM-INF:BANDWIDTH=1500000,RESOLUTION=1280x720,CODECS="avc1.4d401f,mp4a.40.2",CLOSED-CAPTIONS=NONE,SUBTITLES="subs"
${this.config.manifestLink}
`;
    this.atomicWrite(path.join(this.config.outDir, "master.m3u8"), content);
  }

  // ---------- housekeeping ----------
  cleanupOldSegmentsLive() {
    const keep = this.config.keepLastNSegments;
    if (this.segmentOrder.length <= keep) return;

    const toRemove = this.segmentOrder.length - keep;
    const subsPath = path.join(this.config.outDir, this.config.subtitlesDir);

    for (let i = 0; i < toRemove; i++) {
      const seq = this.segmentOrder[i];
      const seg = this.segments.get(seq);
      if (!seg) continue;
      const vttPath = path.join(subsPath, `${seg.baseName}.vtt`);
      if (fs.existsSync(vttPath)) {
        fs.unlinkSync(vttPath);
        console.log(`🗑️  removed old VTT: ${seg.baseName}.vtt`);
      }
      this.segments.delete(seq);
    }
    this.segmentOrder = this.segmentOrder.slice(toRemove);
  }

  // ---------- safe write (Windows-friendly) ----------
  atomicWrite(filePath, content) {
    const tmp = `${filePath}.tmp`;
    fs.writeFileSync(tmp, content, "utf8");
    try {
      fs.renameSync(tmp, filePath);
    } catch (e) {
      if (e.code === "EPERM" || e.code === "EBUSY" || e.code === "EXDEV") {
        try {
          fs.copyFileSync(tmp, filePath);
          fs.unlinkSync(tmp);
        } catch (e2) {
          try { fs.unlinkSync(tmp); } catch {}
          throw e2;
        }
      } else {
        try { fs.unlinkSync(tmp); } catch {}
        throw e;
      }
    }
  }
}

// ===== bootstrap =====
const service = new LiveHLSSubtitlesService();
process.on("SIGINT", () => { service.stop(); process.exit(0); });
process.on("SIGTERM", () => { service.stop(); process.exit(0); });
service.start().catch((err) => {
  console.error("❌ Failed to start:", err);
  process.exit(1);
});
