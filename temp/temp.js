// vlc-hls-subtitles.js
const io = require("socket.io-client");
const fs = require("fs");
const path = require("path");
const https = require("https");
const http = require("http");
const moment = require("moment");

const config = {
  // --- STT socket ---
  socketUrl: "ws://3.19.41.145:8080",
  userId: "user123",
  videoSource: "WISEDV_01",
  sourceLink: "http://15.204.53.67:5560/NIC/SD480/SD480.m3u8",
  language: "hi",

  // --- Video (media) playlist you poll ---
  manifestLink: "http://3.19.41.145:8080/liveStream.m3u8",

  // --- Poll cadence ---
  manifestPollMs: 3000,

  // --- Output layout ---
  outDir: "./output",
  subtitlesDir: "subtitles",
  keepLastNSegments: 120,

  downloadMediaSegments: false,
};

class LiveHLSSubtitlesService {
  constructor(cfg = config) {
    this.config = cfg;
    this.socket = null;

    this.segments = new Map(); // seq -> segment
    this.segmentOrder = []; // ordered window of seqs
    this.currentMediaSequence = null;
    this.currentDiscontinuitySequence = null;
    this.transcriptBuffer = [];
    this.isRunning = false;

    this.baseProgramDateTime = null; // absolute UTC seconds of first segment
    this.programDateTime = null
    this.ensureDirectories();
  }

  ensureDirectories() {
    if (!fs.existsSync(this.config.outDir))
      fs.mkdirSync(this.config.outDir, { recursive: true });
    const subsPath = path.join(this.config.outDir, this.config.subtitlesDir);
    if (!fs.existsSync(subsPath)) fs.mkdirSync(subsPath, { recursive: true });
  }

  async start() {
    console.log("🚀 Starting Live HLS Subtitles Service (VLC-friendly)…");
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
    console.log("🔌 Connecting to WebSocket…");
    this.socket = io(this.config.socketUrl, {
      transports: ["websocket"],
      timeout: 10000,
      reconnection: true,
      reconnectionDelay: 2000,
      reconnectionAttempts: 10,
    });

    this.socket.on("connect", () => {
      console.log("✅ WebSocket connected");
      this.socket.emit("resetEverything", null);
      this.socket.emit("requestStart", {
        source: this.config.videoSource,
        sourceLink: this.config.sourceLink,
        language: this.config.language,
        id: this.config.userId,
      });
      console.log(`📡 Requested transcription for ${this.config.videoSource}`);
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

  handleTranscript(data) {
    try {
      const t = data?.transcriptions;
      if (!t) return;
      // Convert transcript times to UTC seconds using moment
      const startTime = moment.unix(t.startTime).utc().unix();
      const endTime = moment.unix(t.endTime).utc().unix();
      this.transcriptBuffer.push({
        startTime,
        endTime,
        text: t.text,
        language: t.language || this.config.language,
      });
      this.mapTranscriptsToSegments();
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
        this.mapTranscriptsToSegments();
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
              this.atomicWrite(
                path.join(this.config.outDir, "video.m3u8"),
                data
              ); // debug snapshot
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
    let isPDateTimeFound = false
    let discontinutiyCount = 0

    for (let i = 0; i < lines.length; i++) {
      const line = lines[i];
      if (line.startsWith("#EXT-X-MEDIA-SEQUENCE:")) {
        mediaSequence = parseInt(line.split(":")[1], 10);
      } else if (line.startsWith("#EXT-X-PROGRAM-DATE-TIME:")) {
        currentPDT = moment.utc(line.slice(25)).unix();
        // console.log("🕒 Found PDT:", currentPDT);
        if (!this.baseProgramDateTime) this.baseProgramDateTime = currentPDT;
        if(!isPDateTimeFound) {
            isPDateTimeFound = true
            this.programDateTime = line.slice(25);
            console.log("🕒 Base PDT:", this.programDateTime,line.slice(25));
        }
      } else if (line.startsWith("#EXT-X-DISCONTINUITY-SEQUENCE:")) {
        discontinutiyCount = parseInt(line.split(":")[1], 10);
        this.currentDiscontinuitySequence = discontinutiyCount;
      }
      else if (line.startsWith("#EXTINF:")) {
        const duration = parseFloat(line.split(":")[1].split(",")[0]);
        const uri =
          lines[i + 1] && !lines[i + 1].startsWith("#") ? lines[i + 1] : null;
        if (!uri) continue;

        const seq = mediaSequence + segIndex;
        const baseName = this.extractBaseName(uri);

        if (!currentPDT) {
          if (newSegments.length)
            currentPDT = newSegments[newSegments.length - 1].endEpoch;
          else if (this.segmentOrder.length) {
            const lastSeq = this.segmentOrder[this.segmentOrder.length - 1];
            const last = this.segments.get(lastSeq);
            currentPDT = last ? last.endEpoch : moment.utc().unix();
          } else currentPDT = moment.utc().unix();
        }

        /**
         * {
          seq: 73915,
          uri: 'http://3.19.41.145:8080/WiseVideo00073915_186699600000.ts',
          baseName: 'WiseVideo00073915_186699600000',
          duration: 6.24,
          startEpoch: 1756196616,
          endEpoch: 1756196616 + 6.24,
          transcripts: [],
          vttGenerated: false
        }
         */
        newSegments.push({
          seq,
          discontinutiyCount,
          uri,
          baseName,
          duration,
          startEpoch: currentPDT,
          endEpoch: currentPDT + duration,
          transcripts: [],
          vttGenerated: false,
        });
        segIndex++;
        currentPDT = null;
      }
    }

    this.updateSegmentsIncremental(newSegments, mediaSequence);
    console.log(
      `📺 Window: ${this.segmentOrder.length} segs, seq ${
        this.currentMediaSequence
      }–${this.currentMediaSequence + this.segmentOrder.length - 1}`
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
      } else {
        console.log(
          `➕ seg #${ns.seq} ${ns.baseName} (${ns.duration.toFixed(2)}s)`
        );
      }
      this.segments.set(ns.seq, ns);
      order.push(ns.seq);
    }
    this.segmentOrder = order;
    this.ensureVTTFiles();
    this.mapTranscriptsToSegments();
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
    }
  }

  // ---------- transcripts → segments ----------
  mapTranscriptsToSegments() {
    if (!this.transcriptBuffer.length || !this.segmentOrder.length) return;

    let mapped = 0,
      generated = 0;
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
        tr.endTime - match.startEpoch - 0.001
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

    if (mapped)
      console.log(
        `🧭 mapped ${mapped} transcripts → generated ${generated} VTTs`
      );
    this.transcriptBuffer = this.transcriptBuffer.filter(
      (t) => t.endTime >= cutoff
    );
  }

  generateVTTForSegment(seg) {
    const subsPath = path.join(this.config.outDir, this.config.subtitlesDir);
    const vttPath = path.join(subsPath, `${seg.baseName}.vtt`);
    // Use baseProgramDateTime for absolute cue timing
    const vtt = this.generateVTTContentAbsolute(
      seg.transcripts,
      this.baseProgramDateTime
    );
    this.atomicWrite(vttPath, vtt);
    console.log(`VTT ${seg.baseName}.vtt (${seg.transcripts.length} cues)`);
  }

  // Generate VTT cues with absolute, continuous timestamps
  generateVTTContentAbsolute(transcripts, baseProgramDateTime) {
    let content = "WEBVTT";
    const sorted = [...transcripts].sort((a, b) => a.startTime - b.startTime);
    let i = 1;
    for (const t of sorted) {
      // Calculate absolute offset from baseProgramDateTime
      const absStart = t.startTime - baseProgramDateTime;
      const absEnd = t.endTime - baseProgramDateTime;
      content += `\n\n${this.formatVTTTime(
        absStart
      )} --> ${this.formatVTTTime(absEnd)}\n${t.text}`;
    }
    return content;
  }

  formatVTTTime(seconds) {
  // Use moment.js to format seconds into hh:mm:ss.mmm for VTT
  const m = moment.utc(seconds * 1000);
  const h = m.format("HH");
  const min = m.format("mm");
  const s = m.format("ss");
  const ms = m.format("SSS");
  return `${h}:${min}:${s}.${ms}`;
  }

  // ---------- playlist writers ----------
  generateSubtitlesPlaylist() {
    if (!this.segmentOrder.length) return;

    const segs = this.segmentOrder
      .map((seq) => this.segments.get(seq))
      .filter(Boolean);
    const maxDur = Math.max(...segs.map((s) => s.duration));
    const target = 6;

    let programDateTime = this.baseProgramDateTime;
    
    let out = "#EXTM3U\n";
    out += "#EXT-X-VERSION:3\n";
    out += `#EXT-X-TARGETDURATION:${target}\n`;
    out += `#EXT-X-MEDIA-SEQUENCE:${this.currentMediaSequence}\n`;
    out += `#EXT-X-DISCONTINUITY-SEQUENCE:${this.currentDiscontinuitySequence}\n`;
    for (const s of segs) {
    // format should be like #EXT-X-PROGRAM-DATE-TIME:2025-09-10T09:58:18.279Z
    out += `#EXT-X-PROGRAM-DATE-TIME:${moment(programDateTime*1000).utc().format("YYYY-MM-DDTHH:mm:ss.SSS")}Z\n`;
      out += `#EXTINF:6.00,\n`;
      out += `./${this.config.subtitlesDir}/${s.baseName}.vtt\n`;
      programDateTime += target;
      console.log('program time', programDateTime);
    }

    this.atomicWrite(path.join(this.config.outDir, "subtitles.m3u8"), out);
    console.log(
      `🎬 subtitles.m3u8 updated: seq ${this.currentMediaSequence}, ${segs.length} items`
    );
  }

  generateMasterPlaylist() {
    const content = `#EXTM3U
#EXT-X-VERSION:3
#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="Hindi",LANGUAGE="${this.config.language}",DEFAULT=YES,AUTOSELECT=YES,URI="subtitles.m3u8"
#EXT-X-STREAM-INF:BANDWIDTH=1500000,RESOLUTION=1280x720,CODECS="avc1.4d401f,mp4a.40.2",CLOSED-CAPTIONS=NONE,SUBTITLES="subs"
http://3.19.41.145:8080/liveStream.m3u8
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
          try {
            fs.unlinkSync(tmp);
          } catch {}
          throw e2;
        }
      } else {
        try {
          fs.unlinkSync(tmp);
        } catch {}
        throw e;
      }
    }
  }
}

// ===== bootstrap =====
const service = new LiveHLSSubtitlesService();
process.on("SIGINT", () => {
  service.stop();
  process.exit(0);
});
process.on("SIGTERM", () => {
  service.stop();
  process.exit(0);
});
service.start().catch((err) => {
  console.error("❌ Failed to start:", err);
  process.exit(1);
});
