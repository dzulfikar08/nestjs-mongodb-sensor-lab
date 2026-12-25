// The game's page: HTML, CSS and script as separate files, so the Content-Security-Policy
// (src/shake.ts) can forbid inline script. No frameworks, nothing fetched from elsewhere.
// Everything shown from the server goes in with textContent, never innerHTML.

export const REPO_URL =
  'https://github.com/dzulfikar08/nestjs-mongodb-sensor-lab';

export const HTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Shake to stress my server</title>
<meta name="description" content="Shake your phone. Every shake is a sensor reading through RabbitMQ, NestJS and MongoDB on a home k3s cluster.">
<link rel="stylesheet" href="/app.css">
<script src="/app.js" defer></script>
</head>
<body>
<main>
  <h1>Shake to stress my server</h1>
  <p class="lead">Your phone becomes a sensor. Every 100 ms it sends one reading through RabbitMQ, a NestJS ingest and into MongoDB, on a Kubernetes cluster running on a MacBook.</p>

  <section id="play">
    <button id="start" type="button">Start shaking</button>
    <p id="hint">20 seconds. Hold on tight.</p>
    <div id="round" hidden>
      <div class="big"><span id="score">0</span><small> points</small></div>
      <div class="bar"><div id="time"></div></div>
      <div class="bar meter"><div id="meter"></div></div>
      <p id="name"></p>
      <p id="stored">Waiting for MongoDB…</p>
    </div>
    <p id="msg" hidden></p>
  </section>

  <section class="stats">
    <div><b id="phones">0</b><span>phones shaking</span></div>
    <div><b id="rate">0</b><span>readings / s</span></div>
    <div><b id="sent">0</b><span>readings sent</span></div>
    <div><b id="watchers">0</b><span>watching</span></div>
  </section>
  <canvas id="chart" width="600" height="120" aria-label="Readings per second, last 2 minutes"></canvas>

  <section class="lists">
    <div><h2>Shaking now</h2><ol id="live"></ol></div>
    <div><h2>Best rounds</h2><ol id="board"></ol></div>
  </section>

  <section class="about">
    <h2>What happens to a shake</h2>
    <p>The page measures your phone's acceleration and sends its mean and peak every 100 ms. A small gateway turns them into a sensor telegram and publishes it to RabbitMQ over MQTT. The ingest stores it in MongoDB in batches, and "MongoDB has your reading" above comes from the database, not from this page.</p>
    <p>Only those motion numbers are sent: no location, no account, no cookies. Your name is made up for the round. Readings are kept for 30 days.</p>
    <p>Source and load tests: <a href="${REPO_URL}" rel="noopener">${REPO_URL.replace('https://', '')}</a></p>
  </section>
</main>
</body>
</html>
`;

export const CSS = `
:root { color-scheme: dark; --bg: #0f1115; --fg: #e8e8ea; --muted: #9aa0aa; --accent: #ffb000; --ok: #3ccf91; --card: #191c22; }
* { box-sizing: border-box; }
body { margin: 0; background: var(--bg); color: var(--fg); font: 16px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }
main { max-width: 640px; margin: 0 auto; padding: 24px 16px 48px; }
h1 { font-size: 1.8rem; margin: 0 0 8px; }
h2 { font-size: 1rem; color: var(--muted); margin: 0 0 8px; font-weight: 600; }
.lead { color: var(--muted); margin: 0 0 20px; }
#play { background: var(--card); border-radius: 16px; padding: 20px; text-align: center; margin-bottom: 20px; }
#start { font: inherit; font-size: 1.3rem; font-weight: 700; padding: 16px 32px; border: 0; border-radius: 999px; background: var(--accent); color: #111; cursor: pointer; }
#start:disabled { opacity: .5; }
#hint, #name, #msg { color: var(--muted); margin: 10px 0 0; }
.big { font-size: 3.5rem; font-weight: 800; line-height: 1.1; font-variant-numeric: tabular-nums; }
.big small { font-size: 1rem; color: var(--muted); font-weight: 400; }
.bar { height: 8px; background: #2a2e36; border-radius: 4px; overflow: hidden; margin: 12px 0 0; }
.bar > div { height: 100%; width: 0; background: var(--muted); transition: width .1s linear; }
.meter { height: 16px; }
.meter > div { background: var(--accent); }
#stored { color: var(--ok); margin: 12px 0 0; font-variant-numeric: tabular-nums; }
.stats { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin-bottom: 12px; }
.stats div { background: var(--card); border-radius: 12px; padding: 10px; text-align: center; }
.stats b { display: block; font-size: 1.3rem; font-variant-numeric: tabular-nums; }
.stats span { font-size: .75rem; color: var(--muted); }
#chart { width: 100%; height: 120px; background: var(--card); border-radius: 12px; display: block; margin-bottom: 20px; }
.lists { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-bottom: 24px; }
ol { margin: 0; padding-left: 1.4em; font-variant-numeric: tabular-nums; }
li { margin: 2px 0; }
li span { color: var(--muted); float: right; }
.about p { color: var(--muted); font-size: .9rem; }
a { color: var(--accent); }
@media (max-width: 480px) { .stats { grid-template-columns: repeat(2, 1fr); } .lists { grid-template-columns: 1fr; } }
`;

// Plain ES5-ish script: string concatenation only (this file is a template literal).
export const JS = `
'use strict';
(function () {
  var $ = function (id) { return document.getElementById(id); };
  var wsUrl = function (role) { return (location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws?role=' + role; };
  var fmt = function (n) { return Math.round(n).toLocaleString('en-US'); };
  var history = [];
  var watch = null, play = null, timer = null, deadline = 0, roundMs = 20000;
  var win = { sum: 0, n: 0, peak: 0 }, sawMotion = false;

  function show(el, on) { $(el).hidden = !on; }
  function message(text) { $('msg').textContent = text; show('msg', !!text); }

  function onState(s) {
    $('phones').textContent = fmt(s.players);
    $('rate').textContent = fmt(s.rate);
    $('sent').textContent = fmt(s.sent);
    $('watchers').textContent = fmt(s.watchers);
    history.push(s.rate);
    if (history.length > 120) history.shift();
    drawChart();
    fill('live', s.live, function (p) { return p.v.toFixed(1) + ' m/s²'; });
    fill('board', s.top, function (p) { return fmt(p.score); });
  }

  function fill(id, rows, right) {
    var ol = $(id);
    while (ol.firstChild) ol.removeChild(ol.firstChild);
    rows.forEach(function (r) {
      var li = document.createElement('li');
      li.textContent = r.name + ' ';
      var span = document.createElement('span');
      span.textContent = right(r);
      li.appendChild(span);
      ol.appendChild(li);
    });
  }

  function drawChart() {
    var c = $('chart'), g = c.getContext('2d');
    var w = c.width = c.clientWidth * (window.devicePixelRatio || 1);
    var h = c.height = c.clientHeight * (window.devicePixelRatio || 1);
    g.clearRect(0, 0, w, h);
    var max = Math.max(10, Math.max.apply(null, history));
    g.strokeStyle = '#ffb000';
    g.lineWidth = 2 * (window.devicePixelRatio || 1);
    g.beginPath();
    history.forEach(function (v, i) {
      var x = (i / 119) * w, y = h - (v / max) * (h - 8) - 4;
      if (i === 0) g.moveTo(x, y); else g.lineTo(x, y);
    });
    g.stroke();
    g.fillStyle = '#9aa0aa';
    g.font = (12 * (window.devicePixelRatio || 1)) + 'px system-ui';
    g.fillText('max ' + fmt(max) + '/s', 8, 16 * (window.devicePixelRatio || 1));
  }

  function connectWatch() {
    if (watch) return;
    watch = new WebSocket(wsUrl('watch'));
    watch.onmessage = function (e) { var m = JSON.parse(e.data); if (m.type === 'state') onState(m); };
    watch.onclose = function () { watch = null; if (!play) setTimeout(connectWatch, 3000); };
  }

  function onMotion(e) {
    var a = e.accelerationIncludingGravity;
    if (!a || a.x === null || a.x === undefined) return;
    sawMotion = true;
    var m = Math.sqrt(a.x * a.x + a.y * a.y + a.z * a.z);
    win.sum += m; win.n++;
    if (m > win.peak) win.peak = m;
  }

  function start() {
    $('start').disabled = true;
    message('');
    var ask = window.DeviceMotionEvent && typeof DeviceMotionEvent.requestPermission === 'function'
      ? DeviceMotionEvent.requestPermission() : Promise.resolve('granted');
    ask.then(function (r) {
      if (r !== 'granted') throw new Error('denied');
      window.addEventListener('devicemotion', onMotion);
      openPlay();
    }).catch(function () {
      message('Motion access was refused. Allow it and try again.');
      $('start').disabled = false;
    });
  }

  function openPlay() {
    if (watch) { watch.onclose = null; watch.close(); watch = null; }
    play = new WebSocket(wsUrl('play'));
    play.onmessage = function (e) {
      var m = JSON.parse(e.data);
      if (m.type === 'state') onState(m);
      else if (m.type === 'hello') begin(m);
      else if (m.type === 'you') onYou(m);
      else if (m.type === 'done') onDone(m);
      else if (m.type === 'refused') message(m.text);
    };
    play.onclose = function () { stop(); play = null; $('start').disabled = false; connectWatch(); };
    play.onerror = function () { message('Could not join. Too many players from your network, or the game is paused.'); };
  }

  function begin(m) {
    roundMs = m.roundMs;
    deadline = Date.now() + roundMs;
    $('name').textContent = 'You are ' + m.name;
    $('score').textContent = '0';
    $('stored').textContent = 'Waiting for MongoDB…';
    show('round', true); show('hint', false);
    $('start').textContent = 'Shake!';
    win = { sum: 0, n: 0, peak: 0 };
    sawMotion = false;
    var started = Date.now();
    timer = setInterval(function () {
      var left = Math.max(0, deadline - Date.now());
      $('time').style.width = (100 * (1 - left / roundMs)) + '%';
      if (win.n > 0) {
        var mean = win.sum / win.n;
        if (play && play.readyState === 1) play.send(mean.toFixed(2) + ',' + win.peak.toFixed(2));
        $('meter').style.width = Math.min(100, (Math.max(0, win.peak - 9.81) / 30) * 100) + '%';
      }
      win = { sum: 0, n: 0, peak: 0 };
      if (!sawMotion && Date.now() - started > 2500) {
        message('No motion sensor found. Open this page on a phone.');
        if (play) play.close();
      }
    }, 1000 / m.hz);
  }

  function onYou(m) {
    $('score').textContent = fmt(m.score);
    if (m.storedSeq !== null) {
      $('stored').textContent = 'MongoDB has your reading #' + (m.storedSeq + 1) + ' of ' + m.sent + ' (stored within ' + (m.lagMs / 1000).toFixed(1) + ' s)';
    }
  }

  function onDone(m) {
    stop();
    var text = 'Done: ' + fmt(m.score) + ' points.';
    if (m.rank) text += ' Number ' + m.rank + ' on the board!';
    message(text);
  }

  function stop() {
    clearInterval(timer); timer = null;
    window.removeEventListener('devicemotion', onMotion);
    $('start').textContent = 'Play again';
    $('meter').style.width = '0';
  }

  $('start').addEventListener('click', start);
  connectWatch();
})();
`;
