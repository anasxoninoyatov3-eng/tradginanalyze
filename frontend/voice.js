"use strict";

// Microphone recording, speech playback and the soundwave visualizer.
const Voice = (() => {
  let context = null;
  let source = null;
  let recorder = null;
  let stream = null;
  let stopTimer = 0;
  let frame = 0;

  function audioContext() {
    context = context || new (window.AudioContext || window.webkitAudioContext)();
    if (context.state === "suspended") context.resume();
    return context;
  }

  // Browsers only allow sound after a user gesture.
  document.addEventListener("pointerdown", audioContext, { once: true });

  function visualize(analyser) {
    const canvas = document.getElementById("wave");
    const ctx = canvas.getContext("2d");
    const data = new Uint8Array(analyser.frequencyBinCount);
    cancelAnimationFrame(frame);
    const draw = () => {
      canvas.width = canvas.clientWidth;
      canvas.height = canvas.clientHeight;
      analyser.getByteFrequencyData(data);
      const bars = 40;
      const step = canvas.width / bars;
      ctx.fillStyle = "#FCD535";
      for (let i = 0; i < bars; i++) {
        const height = Math.max(2, (data[i] / 255) * canvas.height);
        ctx.fillRect(i * step, (canvas.height - height) / 2, step * 0.6, height);
      }
      frame = requestAnimationFrame(draw);
    };
    draw();
  }

  function stopVisualizer() {
    cancelAnimationFrame(frame);
    const canvas = document.getElementById("wave");
    canvas.getContext("2d").clearRect(0, 0, canvas.width, canvas.height);
  }

  function stopSpeaking() {
    if (source) {
      source.onended = null;
      source.stop();
      source = null;
    }
    window.speechSynthesis?.cancel();
    stopVisualizer();
  }

  async function play(bytes) {
    const ctx = audioContext();
    const buffer = await ctx.decodeAudioData(bytes);
    stopSpeaking();
    const analyser = ctx.createAnalyser();
    analyser.fftSize = 128;
    source = ctx.createBufferSource();
    source.buffer = buffer;
    source.connect(analyser);
    analyser.connect(ctx.destination);
    source.onended = () => { source = null; stopVisualizer(); };
    source.start();
    visualize(analyser);
  }

  // Used only when neither server voice is available.
  function speakWithBrowser(text) {
    if (!window.speechSynthesis) return;
    stopSpeaking();
    const utterance = new SpeechSynthesisUtterance(text);
    utterance.lang = "uz-UZ";
    window.speechSynthesis.speak(utterance);
  }

  // Convert whatever the browser recorded into 16 kHz mono WAV.
  async function toWavBase64(blob) {
    const decoded = await audioContext().decodeAudioData(await blob.arrayBuffer());
    const rate = 16000;
    const offline = new OfflineAudioContext(1, Math.ceil(decoded.duration * rate), rate);
    const node = offline.createBufferSource();
    node.buffer = decoded;
    node.connect(offline.destination);
    node.start();
    const samples = (await offline.startRendering()).getChannelData(0);
    const view = new DataView(new ArrayBuffer(44 + samples.length * 2));
    const text = (offset, value) => [...value].forEach((c, i) => view.setUint8(offset + i, c.charCodeAt(0)));
    text(0, "RIFF"); view.setUint32(4, 36 + samples.length * 2, true); text(8, "WAVE");
    text(12, "fmt "); view.setUint32(16, 16, true); view.setUint16(20, 1, true); view.setUint16(22, 1, true);
    view.setUint32(24, rate, true); view.setUint32(28, rate * 2, true); view.setUint16(32, 2, true); view.setUint16(34, 16, true);
    text(36, "data"); view.setUint32(40, samples.length * 2, true);
    samples.forEach((s, i) => view.setInt16(44 + i * 2, Math.max(-1, Math.min(1, s)) * 0x7fff, true));
    let binary = "";
    const bytes = new Uint8Array(view.buffer);
    for (let i = 0; i < bytes.length; i += 0x8000) binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
    return btoa(binary);
  }

  const supported = () => window.isSecureContext && !!navigator.mediaDevices?.getUserMedia && !!window.MediaRecorder;

  async function start(onAudio, onError) {
    stopSpeaking();
    stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    const ctx = audioContext();
    const analyser = ctx.createAnalyser();
    analyser.fftSize = 128;
    ctx.createMediaStreamSource(stream).connect(analyser);
    visualize(analyser);
    const chunks = [];
    recorder = new MediaRecorder(stream);
    recorder.ondataavailable = (event) => chunks.push(event.data);
    recorder.onstop = async () => {
      stream.getTracks().forEach((track) => track.stop());
      clearTimeout(stopTimer);
      stopVisualizer();
      recorder = null;
      document.getElementById("mic").classList.remove("recording");
      try {
        await onAudio(await toWavBase64(new Blob(chunks, { type: chunks[0]?.type })));
      } catch (error) {
        onError(error);
      }
    };
    recorder.start();
    stopTimer = setTimeout(stop, 20000);
    document.getElementById("mic").classList.add("recording");
  }

  function stop() {
    if (recorder?.state === "recording") recorder.stop();
  }

  // Hands-free: record continuously and send each utterance once the speaker pauses.
  let listening = null;

  async function listen(onAudio, onError, isBusy) {
    const mic = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true } });
    const ctx = audioContext();
    const analyser = ctx.createAnalyser();
    analyser.fftSize = 1024;
    ctx.createMediaStreamSource(mic).connect(analyser);
    const samples = new Float32Array(analyser.fftSize);
    let take = null, chunks = [], spoken = 0, quiet = 0, idle = 0, noise = 0.01, last = 0;

    function record() {
      chunks = []; spoken = 0; quiet = 0; idle = 0; last = performance.now();
      take = new MediaRecorder(mic);
      const own = chunks;
      take.ondataavailable = (event) => own.push(event.data);
      take.start();
    }

    function finish(send) {
      const done = take, own = chunks;
      take = null;
      if (!done) return;
      done.onstop = async () => {
        if (!send) return;
        try {
          await onAudio(await toWavBase64(new Blob(own, { type: own[0]?.type })));
        } catch (error) {
          onError(error);
        }
      };
      done.stop();
    }

    const timer = setInterval(() => {
      // Never listen to our own spoken answer or while a question is being processed.
      if (source || window.speechSynthesis?.speaking || isBusy() || recorder) { finish(false); return; }
      if (!take) { record(); return; }
      // Measure real time: background tabs run timers far less often than asked.
      const now = performance.now(), passed = now - last;
      last = now;
      analyser.getFloatTimeDomainData(samples);
      const level = Math.sqrt(samples.reduce((sum, x) => sum + x * x, 0) / samples.length);
      if (level > Math.max(0.025, noise * 3)) {
        spoken += passed; quiet = 0;
      } else {
        noise = noise * 0.95 + level * 0.05;
        if (spoken) quiet += passed; else idle += passed;
      }
      if (spoken && (quiet >= 1200 || spoken + quiet >= 15000)) finish(spoken >= 500);
      else if (idle >= 5000 && !spoken) finish(false); // drop long silence
    }, 100);

    listening = () => { clearInterval(timer); finish(false); mic.getTracks().forEach((track) => track.stop()); stopVisualizer(); };
    visualize(analyser);
  }

  function stopListening() {
    listening?.();
    listening = null;
  }

  return { play, listen, stopListening, hearing: () => !!listening, speakWithBrowser, stopSpeaking, start, stop, supported, recording: () => !!recorder };
})();
