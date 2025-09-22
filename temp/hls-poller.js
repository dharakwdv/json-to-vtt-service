// // hls-poller.js
// import fs from "fs";
// import fetch from "node-fetch";

// const playlistUrl = "http://15.204.53.67:5560/NIC/SD480/SD480.m3u8";
// const outputFile = "playlist-log.txt";

// let lastSequence = -1; // track last seen sequence number

// async function pollPlaylist() {
//   try {
//     console.log("Polling playlist...");
//     const res = await fetch(playlistUrl);
//     if (!res.ok) {
//       console.error("Failed to fetch playlist:", res.statusText);
//       return;
//     }

//     const text = await res.text();
//     const lines = text.split("\n").map(l => l.trim()).filter(Boolean);

//     // Extract media sequence from header
//     const seqLine = lines.find(l => l.startsWith("#EXT-X-MEDIA-SEQUENCE"));
//     let mediaSequence = seqLine ? parseInt(seqLine.split(":")[1], 10) : 0;

//     // Extract all segment entries (#EXTINF and filename pairs)
//     const segments = [];
//     for (let i = 0; i < lines.length; i++) {
//       if (lines[i].startsWith("#EXTINF")) {
//         const duration = parseFloat(lines[i].split(":")[1]);
//         const filename = lines[i + 1];
//         segments.push({ sequence: mediaSequence++, duration, filename });
//       }
//     }

//     // Log only newer segments
//     const newSegments = segments.filter(seg => seg.sequence > lastSequence);

//     for (const seg of newSegments) {
//       const logLine = `${seg.sequence}, duration=${seg.duration}, file=${seg.filename}`;
//       fs.appendFileSync(outputFile, logLine + "\n", "utf-8");
//       console.log("New segment logged:", logLine);
//     }

//     // Update lastSequence if new segments found
//     if (newSegments.length > 0) {
//       lastSequence = newSegments[newSegments.length - 1].sequence;
//     }

//   } catch (err) {
//     console.error("Error polling playlist:", err);
//   }
// }

// // Poll every 5 seconds
// setInterval(pollPlaylist, 5000);

// // Run immediately on start
// pollPlaylist();
